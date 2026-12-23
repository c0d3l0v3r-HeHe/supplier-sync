"""
SupplierSync node agent: lets this computer run sync workers for a main computer on the same local network.

It calls the main computer; the main computer never connects to it. Every ~3 s it posts to CONTROL_URL (the main computer's
console, agent port 8880) who it is and, once paired, how its workers are doing; the answer says what is wanted: how many
workers, where they connect (Kafka, PostgreSQL, the trainer for models) and which worker image, which it downloads from the
trainer. So this computer needs no open port: only connections out, like a browser's. Pairing: this computer shows a
6-digit code; the console's admin types it; only then does the answer carry a token, addresses and secrets.

Ports:
  8870  optional, only if published (-p 8870:8870): the older way, where the main computer's console connects to the agent
          GET  /hello                 who this is: name, system, cores and memory as Docker sees them, paired or not (no secrets)
          POST /pair                  {code, main_host, console}: the 6-digit code shown on this computer -> a token
        with "Authorization: Bearer <token>":
          POST /config                {kafka, database_url, models_url, image_url, partitions}: where the workers connect
          POST /image                 {url?}: fetch the worker image from the main computer and load it (docker load)
          PUT  /workers               {count}: how many workers the main computer asks for (capped by this computer's limits)
          GET  /status                workers, their partitions and CPU, limits, image, last contact
          POST /unpair                stop and remove the workers, forget the main computer
  8871  this computer's own console (published on 127.0.0.1 only: only someone at this computer can change the limits)
          GET  /                      the page
          GET  /local/state           the same as /status, plus the pairing code
          PUT  /local/limits          {cores, cpuset, threads, memory_mb, max_workers}
          POST /local/pause, /local/resume, /local/new-code, /local/unpair      PUT /local/name {name}

The agent drives this computer's Docker through its socket (mounted from the host): it creates, limits and removes the worker
containers, nothing else. Workers are ordinary members of the main computer's Kafka consumer group: Kafka gives them partitions
(cities) and takes them back when they stop. Limits apply by recreating a worker; Kafka moves its cities meanwhile.
"""
import asyncio
import hashlib
import json
import os
import re
import secrets
import time
from pathlib import Path

from aiohttp import ClientSession, ClientTimeout, UnixConnector, web

VERSION = "1"
DATA = Path(os.environ.get("DATA_DIR", "/data"))
STATE = DATA / "state.json"
WEB = Path(__file__).with_name("web")
SOCK = os.environ.get("DOCKER_SOCK", "/var/run/docker.sock")
IMAGE = os.environ.get("WORKER_IMAGE", "hackvoyage/sync-worker")
LAN_PORT, OWNER_PORT = int(os.environ.get("PORT", 8870)), int(os.environ.get("OWNER_PORT", 8871))
CONTROL_URL = os.environ.get("CONTROL_URL", "").rstrip("/")        # the main computer's console, agent port: http://<main>:8880
POLL_EVERY = float(os.environ.get("POLL_EVERY", 3))
DEFAULT_LIMITS = dict(cores=0, cpuset="", threads=4, memory_mb=0, max_workers=4)
MAX_TRIES = 5                                        # wrong pairing codes before a new code and a pause


def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)


def slug(s):
    return re.sub(r"[^a-z0-9-]+", "-", (s or "node").lower()).strip("-")[:20] or "node"


class Docker:
    """The few Docker Engine API calls the agent needs, over the mounted socket."""
    def __init__(self):
        self.s = None

    async def session(self):
        if self.s is None or self.s.closed:
            self.s = ClientSession(connector=UnixConnector(path=SOCK), timeout=ClientTimeout(total=None, sock_connect=5))
        return self.s

    async def req(self, method, path, body=None, data=None, headers=None, raw=False, timeout=30):
        s = await self.session()
        async with s.request(method, "http://docker" + path, json=body, data=data, headers=headers,
                             timeout=ClientTimeout(total=timeout)) as r:
            b = await r.read()
            if r.status >= 400:
                try:
                    msg = json.loads(b).get("message", b.decode(errors="replace"))
                except ValueError:
                    msg = b.decode(errors="replace")
                raise RuntimeError(f"docker {method} {path.split('?')[0]}: {r.status} {msg}")
            if raw:
                return b
            return json.loads(b) if b.strip() else None


class Agent:
    def __init__(self):
        self.d = Docker()
        self.lock = asyncio.Lock()
        self.st = self.load()
        self.info, self.workers, self.image = {}, [], dict(state="unknown")
        self.tries, self.locked_until, self.last_contact = 0, 0.0, None
        self.control = dict(state="not started", error=None, last_ok=None)
        if not self.st.get("token") and not self.st.get("code"):
            self.new_code()

    # ---------------------------------------------------------------- state on disk
    def load(self):
        try:
            st = json.loads(STATE.read_text())
        except (OSError, ValueError):
            st = {}
        st.setdefault("id", secrets.token_hex(2))
        st.setdefault("name", os.environ.get("COMPUTER_NAME") or os.uname().nodename)
        st["limits"] = {**DEFAULT_LIMITS, **st.get("limits", {})}
        st.setdefault("wanted", 0)
        st.setdefault("paused", False)
        st.setdefault("main_url", os.environ.get("MAIN_URL", ""))
        st.setdefault("key", secrets.token_urlsafe(32))     # proves to the main computer that later calls come from this agent
        if os.environ.get("CONTROL_URL"):
            st["control_url"] = CONTROL_URL
        return st

    def save(self):
        DATA.mkdir(parents=True, exist_ok=True)
        tmp = STATE.with_suffix(".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            json.dump(self.st, f, indent=2)
        os.replace(tmp, STATE)

    def new_code(self):
        self.st["code"] = f"{secrets.randbelow(10 ** 6):06d}"
        self.tries = 0
        self.save()
        log(f"pairing code: {self.st['code']}  (also on this computer's console, http://localhost:{OWNER_PORT})")

    # ---------------------------------------------------------------- what this computer has
    async def refresh_info(self):
        i = await self.d.req("GET", "/info")
        load = mem_avail = None
        try:
            load = float(Path("/proc/loadavg").read_text().split()[0])
            mem_avail = int(re.search(r"MemAvailable:\s+(\d+)", Path("/proc/meminfo").read_text()).group(1)) * 1024
        except (OSError, AttributeError, ValueError):
            pass
        self.info = dict(cores=i.get("NCPU"), memory=i.get("MemTotal"), memory_available=mem_avail, load=load,
                         os=i.get("OperatingSystem"), os_type=i.get("OSType"), kernel=i.get("KernelVersion"),
                         docker=i.get("ServerVersion"), docker_host=i.get("Name"))
        try:
            im = await self.d.req("GET", f"/images/{IMAGE}/json")
            self.image.update(present=True, id=im["Id"][7:19], full_id=im["Id"], created=im.get("Created", "")[:19])
            if self.image.get("state") in ("unknown", "missing"):
                self.image["state"] = "present"
        except RuntimeError:
            self.image.update(present=False)
            if self.image.get("state") in ("unknown", "present"):
                self.image["state"] = "missing"

    def hello(self):
        return dict(agent="supplier-sync-node-agent", version=VERSION, id=self.st["id"], name=self.st["name"],
                    os=self.info.get("os"), os_type=self.info.get("os_type"), cores=self.info.get("cores"), memory=self.info.get("memory"),
                    docker=self.info.get("docker"), paired=bool(self.st.get("token")), paired_with=self.st.get("console"),
                    main_host=self.st.get("main_host"), owner_port=OWNER_PORT, mode=self.st.get("mode") or ("outbound" if CONTROL_URL else "inbound"))

    # ---------------------------------------------------------------- workers
    def prefix(self):
        return f"ssync-{slug(self.st['name'])}-{self.st['id']}-w"

    def allowed(self):
        """How many workers run here: what the main computer asks for, capped by this computer's owner."""
        if self.st["paused"] or not self.st.get("token") or not self.st.get("config"):
            return 0
        return max(0, min(int(self.st["wanted"]), int(self.st["limits"]["max_workers"])))

    def spec(self, n):
        """The container of one of n workers; its hash decides whether a running one must be recreated."""
        lim, cfg = self.st["limits"], self.st["config"]
        host = f"{slug(self.st['name'])}-w"
        env = [f"KAFKA={cfg['kafka']}", f"DATABASE_URL={cfg['database_url']}", f"MODELS_URL={cfg.get('models_url', '')}",
               f"THREADS={lim['threads']}", f"PARTITIONS={cfg.get('partitions', 16)}"]
        hc = dict(RestartPolicy=dict(Name="unless-stopped"), LogConfig=dict(Type="json-file", Config={"max-size": "10m", "max-file": "2"}))
        if lim["cores"]:
            hc["NanoCpus"] = int(float(lim["cores"]) / n * 1e9)
        if lim["cpuset"]:
            hc["CpusetCpus"] = lim["cpuset"]
        if lim["memory_mb"]:
            hc["Memory"] = int(lim["memory_mb"] / n) * 1024 * 1024
        body = dict(Image=IMAGE, Cmd=["match"], Env=env, HostConfig=hc)
        h = hashlib.sha1(json.dumps([body, self.image.get("id")], sort_keys=True).encode()).hexdigest()[:12]
        return host, body, h

    async def listed(self):
        f = json.dumps({"label": [f"supplier-sync.agent={self.st['id']}"]})
        return await self.d.req("GET", f"/containers/json?all=1&filters={f}")

    async def apply(self):
        """Make the running workers what is wanted now: the right number, with the current limits and connection."""
        async with self.lock:
            have = {c["Names"][0].lstrip("/"): c for c in await self.listed()}
            n = self.allowed()
            if n and not self.image.get("present"):
                n = 0
                self.image["note"] = "no worker image yet: it is downloaded from the main computer after pairing"
            keep = set()
            if n:
                host, body, h = self.spec(n)
                for i in range(1, n + 1):
                    name = f"{self.prefix()}{i}"
                    c = have.get(name)
                    if c and c["Labels"].get("supplier-sync.spec") == h and c["State"] == "running":
                        keep.add(name)
                        continue
                    if c:
                        await self.d.req("DELETE", f"/containers/{c['Id']}?force=1")
                    b = dict(body, Hostname=f"{host}{i}", Labels={"supplier-sync.role": "worker", "supplier-sync.agent": self.st["id"],
                                                                 "supplier-sync.spec": h})
                    r = await self.d.req("POST", f"/containers/create?name={name}", b)
                    await self.d.req("POST", f"/containers/{r['Id']}/start")
                    keep.add(name)
                    log(f"started {name} ({b['Hostname']})")
            for name, c in have.items():
                if name not in keep:
                    await self.d.req("POST", f"/containers/{c['Id']}/stop?t=10", timeout=30)
                    await self.d.req("DELETE", f"/containers/{c['Id']}?force=1")
                    log(f"stopped {name}")
        await self.refresh_workers()

    async def worker_detail(self, c):
        """CPU use, memory and the partitions Kafka gave it (the worker logs 'assigned partitions [..]' at every rebalance)."""
        w = dict(name=c["Names"][0].lstrip("/"), state=c["State"], status=c.get("Status"), id=c["Id"][:12], partitions=None, cpu=None, memory=None)
        try:
            host = (await self.d.req("GET", f"/containers/{c['Id']}/json")).get("Config", {}).get("Hostname")
            w["hostname"] = host
            if c["State"] == "running":
                s = await self.d.req("GET", f"/containers/{c['Id']}/stats?stream=false", timeout=10)
                cpu, pre = s["cpu_stats"], s["precpu_stats"]
                dc = cpu["cpu_usage"]["total_usage"] - pre.get("cpu_usage", {}).get("total_usage", 0)
                ds = cpu.get("system_cpu_usage", 0) - pre.get("system_cpu_usage", 0)
                w["cpu"] = round(dc / ds * cpu.get("online_cpus", 1) * 100, 1) if ds > 0 else 0.0
                w["memory"] = s.get("memory_stats", {}).get("usage")
            raw = await self.d.req("GET", f"/containers/{c['Id']}/logs?stdout=1&stderr=1&tail=5000", raw=True)
            text, i = [], 0
            while i + 8 <= len(raw):                            # the log stream: 8-byte header per frame (no TTY)
                size = int.from_bytes(raw[i + 4:i + 8], "big")
                text.append(raw[i + 8:i + 8 + size].decode(errors="replace"))
                i += 8 + size
            found = re.findall(r"assigned partitions \[([0-9, ]*)\]", "".join(text))
            if found:
                w["partitions"] = [int(x) for x in found[-1].replace(" ", "").split(",") if x]
        except (RuntimeError, KeyError, asyncio.TimeoutError):
            pass
        return w

    async def refresh_workers(self):
        try:
            self.workers = sorted(await asyncio.gather(*(self.worker_detail(c) for c in await self.listed())), key=lambda w: w["name"])
        except RuntimeError as e:
            log("docker:", e)

    async def loop(self):
        while True:
            try:
                await self.refresh_info()
                await self.refresh_workers()
                running = sum(w["state"] == "running" for w in self.workers)
                if running != self.allowed() and self.image.get("present") and not self.lock.locked():
                    log(f"{running} workers running, {self.allowed()} wanted: starting or stopping workers")
                    await self.apply()                  # a worker that died or was killed comes back; Kafka gives it cities again
            except Exception as e:                      # Docker restarting, for instance: try again
                log("refresh:", type(e).__name__, e)
            await asyncio.sleep(5)

    # ---------------------------------------------------------------- the worker image, from the main computer
    async def load_image(self, url):
        self.image.update(state="loading", url=url, bytes=0, started=time.time(), error=None, note=None)
        try:
            async with ClientSession(timeout=ClientTimeout(total=None, sock_connect=10, sock_read=120)) as s:
                async with s.get(url) as r:
                    if r.status != 200:
                        raise RuntimeError(f"{url}: {r.status} {(await r.text())[:200]}")
                    self.image["size"] = r.content_length

                    async def body():
                        async for chunk in r.content.iter_chunked(1 << 20):
                            self.image["bytes"] += len(chunk)
                            yield chunk
                    out = await self.d.req("POST", "/images/load?quiet=1", data=body(), headers={"Content-Type": "application/x-tar"},
                                           raw=True, timeout=1800)
            msgs = [json.loads(x) for x in out.decode().splitlines() if x.strip().startswith("{")]
            err = next((m["error"] for m in msgs if m.get("error")), None)
            if err:
                raise RuntimeError(err)
            self.image.update(state="loaded", finished=time.time(), seconds=round(time.time() - self.image["started"], 1),
                              loaded=" ".join(m.get("stream", "").strip() for m in msgs if m.get("stream")))
            log(f"worker image loaded from {url} in {self.image['seconds']} s")
            await self.refresh_info()
            await self.apply()
        except Exception as e:
            self.image.update(state="failed", error=f"{type(e).__name__}: {e}", finished=time.time())
            log("image:", self.image["error"])

    # ---------------------------------------------------------------- calling the main computer (the default)
    def code_hash(self):
        """What the main computer gets instead of the code: it checks the code its admin types against this."""
        return hashlib.sha256(f"{self.st['id']}:{self.st.get('code') or ''}".encode()).hexdigest() if self.st.get("code") else None

    def forget_main(self, why):
        log(f"unpaired: {why}")
        self.st.update(token=None, config=None, wanted=0, console=None, main_host=None, paired_at=None, mode=None, image_nonce=None)
        self.save()
        self.new_code()

    async def call_home(self, s):
        """One round: say who this is (and, paired, how the workers are); do what the answer asks."""
        outbound = self.st.get("mode") == "outbound" and self.st.get("token")
        body = dict(agent_id=self.st["id"], key=self.st["key"], code_hash=None if outbound else self.code_hash(), hello=self.hello())
        if outbound:
            st = self.status()
            body["status"] = {k: st[k] for k in ("info", "limits", "wanted", "allowed", "limited_by_owner", "paused", "running", "workers",
                                                 "partitions", "image", "name")}
        headers = {"Authorization": f"Bearer {self.st['token']}"} if outbound else None
        async with s.post(f"{self.st['control_url']}/agent/poll", json=body, headers=headers) as r:
            d = await r.json(content_type=None)
            status = r.status
        self.control.update(error=None, last_ok=time.time())
        if status == 401 and outbound:                             # removed in the main computer's console
            self.control["state"] = "removed"
            self.forget_main("removed in the main computer's console")
            await self.apply()
            return
        if status != 200:
            raise RuntimeError(f"{status}: {d.get('error', '')}")
        if d.get("state") == "waiting":
            self.control["state"] = "waiting for the code"
            if self.st.get("mode") == "outbound" and self.st.get("token"):
                self.forget_main("the main computer no longer knows this agent")
                await self.apply()
            elif d.get("new_code"):
                log("too many wrong codes were typed on the main computer: a new code")
                self.new_code()
            return
        if d.get("state") != "paired":
            return
        self.last_contact = time.time()
        changed = False
        if d.get("token") and d["token"] != self.st.get("token"):     # the admin typed the right code: paired
            self.st.update(token=d["token"], mode="outbound", code=None, paired_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                           console=str(d.get("console") or "main computer")[:60], main_host=str(d.get("main_host") or "")[:60])
            log(f"paired with {self.st['console']}")
            changed = True
        self.control["state"] = "paired"
        cfg = {k: d["config"][k] for k in ("kafka", "database_url", "models_url", "image_url", "partitions") if (d.get("config") or {}).get(k) is not None}
        if cfg and cfg != self.st.get("config"):
            self.st["config"], changed = cfg, True
        if d.get("wanted") is not None and int(d["wanted"]) != int(self.st["wanted"]):
            self.st["wanted"], changed = int(d["wanted"]), True
        if changed:
            self.save()
        im = d.get("image") or {}
        if im.get("url") and self.image.get("state") != "loading":
            stale = im.get("id") and im["id"] != self.image.get("full_id")
            again = im.get("nonce") is not None and im["nonce"] != self.st.get("image_nonce")
            if not self.image.get("present") or stale or again:
                self.st["image_nonce"] = im.get("nonce")
                self.save()
                log("downloading the worker image: " + ("none here yet" if not self.image.get("present") else "the main computer has a newer one" if stale else "asked again"))
                asyncio.create_task(self.load_image(im["url"]))
                return
        if changed:
            await self.apply()

    async def poll_loop(self):
        if not self.st.get("control_url"):
            log("no CONTROL_URL: not calling a main computer (only the older inbound pairing on port 8870 works)")
            return
        log(f"calling the main computer at {self.st['control_url']} every {POLL_EVERY:g} s")
        async with ClientSession(timeout=ClientTimeout(total=20, sock_connect=5)) as s:
            while True:
                if self.st.get("mode") != "inbound" or not self.st.get("token"):
                    try:
                        await self.call_home(s)
                    except Exception as e:
                        err = f"{type(e).__name__}: {e}"
                        if err != self.control.get("error"):
                            log("main computer:", err)
                        self.control.update(state="cannot reach the main computer", error=err)
                await asyncio.sleep(POLL_EVERY)

    # ---------------------------------------------------------------- what the consoles see
    def status(self, owner=False):
        cfg = dict(self.st.get("config") or {})
        if cfg.get("database_url"):
            cfg["database_url"] = re.sub(r"://([^:/@]+):[^@]*@", r"://\1:***@", cfg["database_url"])
        n_parts = sum(len(w["partitions"] or []) for w in self.workers if w["state"] == "running")
        d = dict(self.hello(), info=self.info, limits=self.st["limits"], wanted=self.st["wanted"], allowed=self.allowed(),
                 limited_by_owner=int(self.st["wanted"]) > int(self.st["limits"]["max_workers"]), paused=self.st["paused"],
                 running=sum(w["state"] == "running" for w in self.workers), workers=self.workers, partitions=n_parts,
                 image=self.image, config=cfg, paired_at=self.st.get("paired_at"), last_contact=self.last_contact, now=time.time(),
                 control=dict(self.control, url=self.st.get("control_url")))
        if owner:
            d.update(code=None if self.st.get("token") else self.st.get("code"), main_url=self.st.get("main_url"),
                     locked_seconds=max(0, round(self.locked_until - time.time())))
        return d


A = Agent()


def jerr(status, msg):
    return web.json_response({"error": msg}, status=status)


async def body(req):
    try:
        b = await req.json()
        return b if isinstance(b, dict) else {}
    except ValueError:
        return {}


def authed(handler):
    async def f(req):
        tok = A.st.get("token")
        given = req.headers.get("Authorization", "").removeprefix("Bearer ").strip()
        if not tok or not secrets.compare_digest(given, tok):
            return jerr(401, "not paired with this computer: pair it again with the code on its console")
        A.last_contact = time.time()
        return await handler(req)
    return f


# ------------------------------------------------------------------ port 8870: the main computer
async def hello(_):
    return web.json_response(A.hello())


async def pair(req):
    b = await body(req)
    if A.st.get("token"):
        return jerr(409, f"already paired with {A.st.get('console') or 'a main computer'}: unpair on this computer's console first")
    if time.time() < A.locked_until:
        return jerr(429, f"too many wrong codes: a new code is on this computer's console; try again in {round(A.locked_until - time.time())} s")
    if not secrets.compare_digest(str(b.get("code", "")).strip(), A.st["code"]):
        A.tries += 1
        if A.tries >= MAX_TRIES:
            A.locked_until = time.time() + 30
            A.new_code()
        return jerr(403, "wrong code: use the 6 digits shown on this computer's console")
    A.st.update(token=secrets.token_urlsafe(24), code=None, mode="inbound", paired_at=time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                console=str(b.get("console") or "main computer")[:60], main_host=str(b.get("main_host") or "")[:60],
                main_url=str(b.get("main_url") or A.st.get("main_url") or "")[:200])
    A.save()
    A.last_contact = time.time()
    log(f"paired with {A.st['console']} ({A.st['main_host']})")
    return web.json_response(dict(token=A.st["token"], **A.hello()))


async def config(req):
    b = await body(req)
    need = ("kafka", "database_url")
    if not all(isinstance(b.get(k), str) and b[k] for k in need):
        return jerr(400, "kafka and database_url are needed")
    A.st["config"] = {k: b[k] for k in ("kafka", "database_url", "models_url", "image_url", "partitions") if b.get(k) is not None}
    A.save()
    asyncio.create_task(A.apply())
    return web.json_response(A.status())


async def image(req):
    b = await body(req)
    url = b.get("url") or (A.st.get("config") or {}).get("image_url")
    if not url:
        return jerr(400, "no image address")
    if A.image.get("state") == "loading":
        return jerr(409, "already loading the worker image")
    asyncio.create_task(A.load_image(url))
    await asyncio.sleep(0.2)
    return web.json_response(dict(image=A.image))


async def workers(req):
    b = await body(req)
    try:
        n = int(b.get("count"))
    except (TypeError, ValueError):
        return jerr(400, "count: a whole number")
    if not 0 <= n <= 64:
        return jerr(400, "count: 0 to 64")
    A.st["wanted"] = n
    A.save()
    try:
        await A.apply()
    except RuntimeError as e:
        return jerr(502, str(e))
    return web.json_response(A.status())


async def status(_):
    return web.json_response(A.status())


async def unpair(_):
    log(f"unpaired from {A.st.get('console')}")
    A.st.update(token=None, config=None, wanted=0, console=None, main_host=None, paired_at=None, mode=None, image_nonce=None)
    A.save()
    await A.apply()
    A.new_code()
    return web.json_response(dict(unpaired=True))


# ------------------------------------------------------------------ port 8871: this computer's owner
async def page(_):
    return web.FileResponse(WEB / "index.html", headers={"Cache-Control": "no-cache"})


async def local_state(_):
    return web.json_response(A.status(owner=True))


async def local_limits(req):
    b, cores = await body(req), A.info.get("cores") or os.cpu_count()
    lim = dict(A.st["limits"])
    try:
        if "cores" in b:
            lim["cores"] = round(float(b["cores"] or 0), 2)
            if not 0 <= lim["cores"] <= cores:
                raise ValueError(f"cores to give: 0 (no limit) to {cores}")
        if "threads" in b:
            lim["threads"] = int(b["threads"])
            if not 1 <= lim["threads"] <= 64:
                raise ValueError("threads per worker: 1 to 64")
        if "memory_mb" in b:
            lim["memory_mb"] = int(b["memory_mb"] or 0)
            if lim["memory_mb"] and lim["memory_mb"] < 256:
                raise ValueError("memory: 0 (no limit) or at least 256 MB")
        if "max_workers" in b:
            lim["max_workers"] = int(b["max_workers"])
            if not 0 <= lim["max_workers"] <= 16:
                raise ValueError("workers allowed here: 0 to 16")
        if "cpuset" in b:
            cs = str(b["cpuset"] or "").replace(" ", "")
            if cs and not re.fullmatch(r"\d+(-\d+)?(,\d+(-\d+)?)*", cs):
                raise ValueError("which cores: like 0-5 or 0,2,4 (empty: any)")
            if cs and max(int(x) for x in re.findall(r"\d+", cs)) >= cores:
                raise ValueError(f"which cores: this computer has cores 0 to {cores - 1}")
            lim["cpuset"] = cs
    except (TypeError, ValueError) as e:
        return jerr(400, str(e))
    A.st["limits"] = lim
    A.save()
    try:
        await A.apply()
    except RuntimeError as e:
        return jerr(502, str(e))
    return web.json_response(A.status(owner=True))


def toggle(paused):
    async def f(_):
        A.st["paused"] = paused
        A.save()
        await A.apply()
        log("paused: workers stopped, their cities go back to the other workers" if paused else "resumed")
        return web.json_response(A.status(owner=True))
    return f


async def local_new_code(_):
    if A.st.get("token"):
        return jerr(409, "already paired: unpair first")
    A.new_code()
    return web.json_response(A.status(owner=True))


async def local_name(req):
    n = str((await body(req)).get("name") or "").strip()[:40]
    if not n:
        return jerr(400, "a name, please")
    A.st["name"] = n
    A.save()
    await A.apply()                                     # worker names carry the computer's name
    return web.json_response(A.status(owner=True))


async def start(app):
    for _ in range(30):
        try:
            await A.refresh_info()
            break
        except Exception as e:
            log("waiting for Docker:", type(e).__name__, e)
            await asyncio.sleep(2)
    try:
        await A.apply()                                  # after a restart of this computer: the same workers again
    except Exception as e:
        log("apply:", type(e).__name__, e)
    app["loop"] = asyncio.create_task(A.loop())
    app["poll"] = asyncio.create_task(A.poll_loop())
    log(f"node agent {A.st['name']} ({A.st['id']}): this computer's console on :{OWNER_PORT}; the older inbound API on :{LAN_PORT} (only if published)")


def main():
    lan = web.Application()
    lan.add_routes([web.get("/hello", hello), web.post("/pair", pair), web.post("/config", authed(config)), web.post("/image", authed(image)),
                    web.put("/workers", authed(workers)), web.get("/status", authed(status)), web.post("/unpair", authed(unpair))])
    owner = web.Application()
    owner.add_routes([web.get("/", page), web.get("/local/state", local_state), web.put("/local/limits", local_limits),
                      web.post("/local/pause", toggle(True)), web.post("/local/resume", toggle(False)), web.post("/local/new-code", local_new_code),
                      web.post("/local/unpair", unpair), web.put("/local/name", local_name)])
    owner.on_startup.append(start)

    async def run():
        runners = []
        for app, port in ((owner, OWNER_PORT), (lan, LAN_PORT)):
            r = web.AppRunner(app)
            await r.setup()
            await web.TCPSite(r, "0.0.0.0", port).start()
            runners.append(r)
        await asyncio.Event().wait()
    asyncio.run(run())


if __name__ == "__main__":
    main()
