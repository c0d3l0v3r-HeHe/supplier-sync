# Workers on another computer

A sync worker is a member of Kafka's consumer group `sync-workers`. It is not sent data: it connects to Kafka, Kafka gives it some of the 16 partitions (cities), and it writes what it merged to TBO's database. So a worker on another computer of the same local network works exactly like the ones here, once it can reach this computer's Kafka, database and trainer. Kafka stays on this computer; the other computer runs only workers.

The node agent is a small container on the other computer. It drives that computer's Docker: it downloads the worker image, starts and limits the workers, and reports them. Its owner decides how much of the computer the main computer may use.

**Every connection goes out from the other computer.** The agent calls the main computer every 3 s and asks what it should run; its workers connect to Kafka, the database and the trainer. Nothing connects into the other computer, so it needs no open port and no firewall rule. This matters on Windows: Docker Desktop and the Windows firewall usually block connections from other computers.

## 1. On the main computer

```bash
sh node-agent/remote.sh on            # or: sh node-agent/remote.sh on <main-computer-ip>
```

It writes `MAIN_HOST` (this computer's address on the local network) and `COMPOSE_FILE` into `.env`, so `docker-compose.remote.yml` is added to every `docker compose` command, and recreates kafka, tbo-db, trainer and console. Data is kept. It also exports the worker and agent images to `node-agent/share/` (about 30 MB and 50 MB) for the other computer to download. After a rebuild, `sh node-agent/remote.sh export` exports them again.

It opens four ports at `MAIN_HOST`:

| Port | What | Used by |
|---|---|---|
| 29092 | Kafka's second listener (`EXTERNAL`); the containers here keep using `kafka:9092` | workers on other computers |
| 5434 | TBO's database | workers on other computers |
| 8860 | the trainer: model files (`/models/<v>/file`), the install scripts (`/install.ps1`, `/install.sh`), the images (`/share/...`) | agents and their workers |
| 8880 | the console's agent port: only `POST /agent/poll` and `/agent/hello`. The console's pages stay on 127.0.0.1 | agents |

**Firewall (main computer only).** Only PostgreSQL has a password; Kafka and the trainer have none, and the trainer's own controls (train, activate, roll back) are reachable on these ports too. Use this on a network you trust, and admit only that network. Docker's published ports bypass `ufw`, so the rule belongs in Docker's own chain (`remote.sh on` prints these with your network filled in):

```bash
sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport 29092 ! -s <local-network>/24 -j DROP
sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport 5434  ! -s <local-network>/24 -j DROP
sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport 8860  ! -s <local-network>/24 -j DROP
sudo iptables -I DOCKER-USER -p tcp -m conntrack --ctorigdstport 8880  ! -s <local-network>/24 -j DROP
```

`sh node-agent/remote.sh off` closes the ports again (`status` shows the state). Workers on other computers then keep trying to connect until they are removed in the console or stopped on their computer.

## 2. On the other computer (Windows)

Needs Docker Desktop with the WSL 2 backend (the default), running. In PowerShell:

```powershell
irm http://<main-computer-ip>:8860/install.ps1 | iex
```

(The console shows the command with the right address under **Settings → Computers**. On Linux or macOS: `curl -fsS http://<main-computer-ip>:8860/install.sh | sh`.)

It downloads the agent image from the main computer (nothing comes from the internet), loads it and starts it, restarting with Docker. No administrator rights are needed. Running it again updates the agent and keeps its pairing. Then open <http://localhost:8871> on that computer: it shows a 6-digit pairing code and *Calling the main computer at …, last answer N s ago*. If it says it cannot reach the main computer, that computer cannot open `http://<main-computer-ip>:8880`: check the remote switch and the main computer's firewall.

- **Firewall.** Nothing to do on this computer: it only connects out.
- **Memory.** Docker Desktop runs containers in a WSL 2 machine that gets, by default, all cores but only half of the computer's memory. The agent's page shows what that machine has. To give it more, create `%UserProfile%\.wslconfig`:
  ```ini
  [wsl2]
  memory=12GB
  processors=16
  ```
  then `wsl --shutdown` and start Docker Desktop again. A worker needs about 400 MB for a 10,000-hotel city.
- **Sleep.** A sleeping laptop is a dead worker: Kafka gives its cities to the others after 10 s, and back when it wakes up.

## 3. Add it, choose how many workers

In the main computer's console, **Settings → Computers**:

1. The other computer appears under **Waiting to be added** within a few seconds of starting its agent, with its name, system, cores and memory. A waiting computer is told nothing: no addresses, no password.
2. Type the 6-digit code shown on its page and click **Add**. Five wrong codes make the agent show a new code. At the agent's next call (about 3 s) it gets a token; from then on every call carries it.
3. The agent downloads the worker image from the trainer (`/share/sync-worker.tar.gz`, about 30 MB), and again only when the main computer's image changes. **Send again** asks for a new download.
4. **Workers asked**, then **Set**: how many workers that computer should run. The agent applies it at its next call, and Kafka moves partitions to them within seconds. More than 16 workers in all is pointless: there are 16 partitions, and the card warns.

**Remove** tells the agent, at its next call, to stop its workers and forget this console; it shows a new code. If the answer carrying the token is lost, the computer goes back to *Waiting to be added*: add it again.

**Older way (fallback).** Where the main computer can reach the other one (no Windows firewall in the way), the card's *Older way* still scans the network or adds by address on port 8870. The install commands no longer open that port, so this needs the agent started with `-p 8870:8870`.

## The other computer's page (http://localhost:8871)

Only reachable from that computer (published on 127.0.0.1). Its owner sets what the main computer may use; the main computer asks and gets at most this:

| Setting | Applied as |
|---|---|
| Cores to give | Docker `NanoCpus`, shared by its workers (0: no limit) |
| Which cores | Docker `CpusetCpus`, e.g. `0-11` for the fast cores of a 12th-gen Intel laptop |
| Threads per worker | the worker's `THREADS`. Each thread works on one partition at a time: with 16 partitions over 6 workers a worker holds 2–3, so more threads than that sit idle (the page says so) |
| Memory limit | Docker `Memory`, shared by its workers (0: no limit) |
| Workers allowed here | the most the main computer gets, 0–16 |
| Pause / Resume | stops the workers; Kafka gives their cities to the others, and takes them back on Resume |

A change restarts the workers there; Kafka moves their cities for those seconds. The page also shows the computer as Docker sees it (cores, memory, load), each worker with its partitions, CPU and memory, and the worker image. A worker that dies or is killed is started again by the agent within 5 s.

## How to check it worked

- The agent's page says it is paired and calling the main computer, with the time of the last answer, and lists its workers with partitions.
- **Settings → Computers** shows the computer *working*, its partitions, and "N workers here · M on other computers".
- On the main computer: `docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group sync-workers --members` lists every worker, here and there.
- Model versions reach them too: activating a version in **Settings → Matcher model** makes every worker, on every computer, log `model: switched from version X to version Y` within a few seconds. Workers on other computers fetch the file from the trainer (`MODELS_URL`).

## Limits

- **Windows is slow to change workers.** Stopping 4 workers takes about 45 s there, starting them 7–9 s.
- **Wi-Fi limits remote workers.** Every change they save crosses the network twice. On home Wi-Fi a second laptop of the same model saved about 4 times fewer changes per second than the main one; see [tests/two_computers/Analysis.md](../tests/two_computers/Analysis.md).
- **One main computer.** Kafka, the database, the ingestor and the trainer stay here. If this computer is off, every worker waits. More computers add processing, not availability.
- **A trusted network only.** Kafka and the trainer have no password, and while the switch is on anyone on the network can reach the trainer's controls (train, activate, roll back). The pairing code and token keep strangers' agents from getting addresses or work; the firewall rule keeps other networks out of this computer. Switch off when the other computers are not needed.
- **`docker compose down -v` forgets the paired computers** (the console keeps them in its volume, so emptying only TBO's database does not). Their agents stay paired: unpair on their page and add them again.
- **16 partitions** (fixed once the topics exist): at most 16 workers have work, and one large city stays with one worker.
- **A different processor type** (an ARM laptop) needs the worker image built for it.

## Files

| File | What |
|---|---|
| `agent.py` | the agent: calls the main computer's `POST /agent/poll` every 3 s (register, pair, desired state, status), downloads the worker image, runs the workers; port 8871 for this computer's owner; port 8870 only for the older scan way |
| `web/index.html` | the owner's page |
| `remote.sh` | on the main computer: open to the network, close, export the images |
| `share/` | the exported images (not in git) |
| `../docker-compose.remote.yml` | the ports `remote.sh on` adds, including the console's agent port 8880 |
