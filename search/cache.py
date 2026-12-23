"""
Prices in Redis.   offers:<room>  hash: offer id -> the converted offer (keeps the newest version)      full:<listing>  "all prices of this hotel at this
supplier are here", set after the supplier answered in full, for FULL_S seconds.

Two writers: the suppliers' live answers, and the feeds. The feeds come from the same Kafka topics the workers read, with an own consumer
group, so a price change reaches the cache without the database in between. An older version never replaces a newer one.
"""
import asyncio
import json
import os
import threading
import time
import uuid

import redis.asyncio as redis
from confluent_kafka import Consumer

from offers import convert

FULL_S, KEEP_S = int(os.environ.get("PRICE_TTL", 900)), 3600
TOPICS = ["supplier.stream", "supplier.batch", "supplier.db"]
# ARGV: keep seconds, then offer id, version, json, ... ; writes those that are newer, returns how many
PUT = """local n = 0
for i = 2, #ARGV, 3 do
  local old = redis.call('HGET', KEYS[1], ARGV[i])
  if not old or tonumber(ARGV[i+1]) >= tonumber(cjson.decode(old).version) then redis.call('HSET', KEYS[1], ARGV[i], ARGV[i+2]); n = n + 1 end
end
redis.call('EXPIRE', KEYS[1], ARGV[1])
return n"""


class Cache:
    def __init__(self, url):
        self.r = redis.from_url(url, decode_responses=True, socket_timeout=1.5, socket_connect_timeout=1)
        self.put = self.r.register_script(PUT)
        self.pushed, self.ok = 0, True

    async def write(self, offers, full=()):
        """offers: converted offers. full: {listing: its rooms}, when these are all the offers the supplier has for it."""
        rooms = {}
        for o in offers:
            rooms.setdefault(o["room"], []).append(o)
        p = self.r.pipeline(transaction=False)
        for listing, own in dict(full).items():
            for room in own:                                                       # offers the supplier no longer has
                if room not in rooms:
                    p.delete("offers:" + room)
            p.set("full:" + listing, 1, ex=FULL_S)
        if len(p):
            await p.execute()
        items = list(rooms.items())
        for i in range(0, len(items), 500):
            p = self.r.pipeline(transaction=False)
            p.script_load(PUT)
            for room, os_ in items[i:i + 500]:
                p.evalsha(self.put.sha, 1, "offers:" + room, KEEP_S, *[x for o in os_ for x in (o["id"], o["version"], json.dumps(o))])
            await p.execute()

    async def read(self, listings):
        """{listing: rooms} -> {listing: [offers]} for those whose prices are all here. Empty when Redis is down."""
        ids = list(listings)
        if not ids:
            return {}
        try:
            have = [i for i, x in zip(ids, await self.r.mget(["full:" + i for i in ids])) if x]
            p = self.r.pipeline(transaction=False)
            for i in have:
                for room in listings[i]:
                    p.hvals("offers:" + room)
            got = iter(await p.execute() if len(p) else [])
            self.ok = True
            return {i: [json.loads(x) for _ in listings[i] for x in next(got)] for i in have}
        except (redis.RedisError, OSError, asyncio.TimeoutError):
            self.ok = False
            return {}

    async def safe_write(self, *a, **k):
        try:
            await self.write(*a, **k)
        except (redis.RedisError, OSError, asyncio.TimeoutError):
            self.ok = False

    def follow(self, kafka):
        """Feed prices -> Redis, in a thread of its own with an own event loop and Redis connection."""
        async def run():
            mine = Cache(os.environ["REDIS_URL"])
            c = Consumer({"bootstrap.servers": kafka, "group.id": "price-cache", "auto.offset.reset": "latest", "enable.auto.commit": False,
                          "client.id": "cache-" + uuid.uuid4().hex[:6]})
            c.subscribe(TOPICS)
            while True:
                msgs = await asyncio.to_thread(c.consume, 2000, 0.1)
                offers = []
                for m in msgs:
                    if m.error():
                        continue
                    try:
                        e = json.loads(m.value())["e"]
                        if e.get("kind") == "rate":
                            offers.append(convert(e))
                    except (ValueError, KeyError, TypeError):
                        pass                                                # the workers record unreadable messages
                while offers:
                    try:
                        await mine.write(offers)
                        break
                    except (redis.RedisError, OSError, asyncio.TimeoutError):
                        await asyncio.sleep(1)
                if msgs:
                    c.commit(asynchronous=True)
                self.pushed += len(offers)

        def forever():
            while True:
                try:
                    asyncio.run(run())
                except Exception as e:
                    print("price cache:", type(e).__name__, e, flush=True)
                    time.sleep(3)
        threading.Thread(target=forever, daemon=True).start()
