"""Result files: tests/results/batch_api/<test>.json (a quick run: tests/results/batch_api/quick/), written again after every measurement."""
import json
import os
import time

from . import system as S


def folder(quick):
    return S.RESULTS / "quick" if quick else S.RESULTS


def new(test, quick, settings):
    return dict(test=test, quick=quick, started=time.strftime("%Y-%m-%dT%H:%M:%S"), machine=S.machine(), settings=settings, points=[])


def save(data, quick=None):
    d = folder(data["quick"] if quick is None else quick)
    d.mkdir(parents=True, exist_ok=True)
    p = d / f"{data['test']}.json"
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, indent=1, default=str))
    os.replace(tmp, p)
    return p


def load(test, quick=False, base=None):
    p = (base or folder(quick)) / f"{test}.json"
    return json.loads(p.read_text()) if p.exists() else None


def thin(rows, keep=600):
    """At most `keep` points of a time series, evenly spread, first and last kept."""
    if len(rows) <= keep:
        return rows
    step = (len(rows) - 1) / (keep - 1)
    return [rows[round(i * step)] for i in range(keep)]
