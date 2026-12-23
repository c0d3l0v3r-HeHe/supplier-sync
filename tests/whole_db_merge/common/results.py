"""Result files (tests/results/whole_db_merge/<suite>.json, saved after every measurement) and the machine they were measured on."""
import json
import os
import platform
import subprocess
import time
from pathlib import Path

from .system import RESULTS, ROOT


def run(*a):
    try:
        return subprocess.run(a, capture_output=True, text=True, timeout=10, cwd=ROOT).stdout.strip()
    except (OSError, subprocess.SubprocessError):
        return ""


def machine():
    info = {}
    for line in run("lscpu").splitlines():
        k, _, v = line.partition(":")
        if k.strip() in ("Model name", "CPU(s)", "Thread(s) per core", "Core(s) per socket", "CPU max MHz"):
            info[k.strip()] = v.strip()
    mem = {ln.split(":")[0]: int(ln.split()[1]) for ln in Path("/proc/meminfo").read_text().splitlines() if ln.split(":")[0] in ("MemTotal", "SwapTotal")}
    power = None
    for d in Path("/sys/class/power_supply").glob("*"):
        if (d / "type").exists() and (d / "type").read_text().strip() == "Mains" and (d / "online").exists():
            power = "mains" if (d / "online").read_text().strip() == "1" else "battery"
    os_name = next((ln.split("=", 1)[1].strip('"') for ln in Path("/etc/os-release").read_text().splitlines() if ln.startswith("PRETTY_NAME=")), "")
    return dict(cpu=info.get("Model name"), threads=os.cpu_count(), cpu_info=info, ram_gb=round(mem.get("MemTotal", 0) / 2 ** 20, 1),
                swap_gb=round(mem.get("SwapTotal", 0) / 2 ** 20, 1), os=os_name, kernel=platform.release(), python=platform.python_version(),
                docker=run("docker", "version", "--format", "{{.Server.Version}}"), power=power, power_profile=run("powerprofilesctl", "get") or None,
                load_at_start=[round(x, 2) for x in os.getloadavg()], commit=run("git", "rev-parse", "--short", "HEAD"),
                uncommitted_changes=bool(run("git", "status", "--porcelain")))


def path(suite, quick=False):
    return RESULTS / f"{suite}{'_quick' if quick else ''}.json"


class Store:
    """One suite's results. A new run starts a new file (the previous one is kept as .prev.json)."""

    def __init__(self, suite, quick=False, plan=None, settings=None, resume=False):
        self.file = path(suite, quick)
        self.file.parent.mkdir(parents=True, exist_ok=True)
        if resume and self.file.exists():
            self.data = json.loads(self.file.read_text())
            return
        if self.file.exists():
            os.replace(self.file, self.file.with_suffix(".prev.json"))
        self.data = dict(suite=suite, quick=quick, started=time.strftime("%Y-%m-%d %H:%M:%S"), machine=machine(), plan=plan, settings=settings or {},
                         measurements=[], sections={})
        self.save()

    def add(self, m):
        self.data["measurements"].append(m)
        self.save()

    def put(self, section, value):
        self.data["sections"][section] = value
        self.save()

    def save(self):
        self.data["updated"] = time.strftime("%Y-%m-%d %H:%M:%S")
        tmp = self.file.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=1))
        os.replace(tmp, self.file)


def load(suite, quick=False):
    f = path(suite, quick)
    return json.loads(f.read_text()) if f.exists() else None
