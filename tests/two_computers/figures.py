"""
Figures and Results.md for the two-computer test, from tests/results/two_computers/merge.json and batch.json.
    python3 tests/two_computers/figures.py
"""
import importlib.util
import json
import os
import statistics
from pathlib import Path

HERE = Path(__file__).resolve().parent
RES = HERE.parent / "results" / "two_computers"
_spec = importlib.util.spec_from_file_location("plot", HERE.parent / "batch_api" / "common" / "plot.py")
P = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(P)

ORDER = [(4, 0), (8, 0), (4, 4), (8, 4), (0, 4)]


def name(local, remote):
    if not remote:
        return f"{local} here"
    if not local:
        return f"{remote} there"
    return f"{local} here\n+ {remote} there"


def load(f):
    p = RES / f
    return json.loads(p.read_text()) if p.exists() else None


def machine():
    cpu = next((x.split(":", 1)[1].strip() for x in open("/proc/cpuinfo") if x.startswith("model name")), "unknown CPU")
    ram = round(int(next(x.split()[1] for x in open("/proc/meminfo") if x.startswith("MemTotal"))) / 2 ** 20, 1)
    return dict(cpu=cpu, threads=os.cpu_count(), ram_gb=ram)


def share(parts, key):
    here = sum(p[key] for p in parts if p["side"] == "here")
    there = sum(p[key] for p in parts if p["side"] == "there")
    return here / max(1, here + there)


def merge_rows(d):
    rows = {}
    for m in d["measurements"] if d else []:
        if "seconds" not in m:
            continue
        k = (m["spec"]["local"], m["group"]["remote"])
        rows.setdefault(k, []).append(m)
    out = []
    for k in ORDER + sorted(set(rows) - set(ORDER)):
        if k not in rows:
            continue
        ms = rows[k]
        out.append(dict(local=k[0], remote=k[1], seconds=[m["seconds"] for m in ms], mean=statistics.mean(m["seconds"] for m in ms),
                        here_share=statistics.mean(share(m["partitions"], "listings") for m in ms),
                        cores=statistics.mean(m["busy_cores_here"] for m in ms), f1=[m["score"]["f1"] for m in ms],
                        fingerprints=sorted({m["fingerprint"] for m in ms}),
                        ingestor=statistics.mean(100 * m.get("ingestor_cpu_s", 0) / m["seconds"] for m in ms)))
    return out


def batch_rows(d):
    rows = {}
    for p in d["points"] if d else []:
        if not p.get("clear_s"):
            continue
        k = (p["spec"]["local"], p["group"]["remote"])
        rows.setdefault(k, []).append(p)
    out = []
    for k in ORDER + sorted(set(rows) - set(ORDER)):
        if k not in rows:
            continue
        ps = rows[k]
        u = lambda key: statistics.mean((p.get("usage") or {}).get(key) or 0 for p in ps)
        here_rates = [x["per_s"] for p in ps for x in p["partitions"] if x["side"] == "here"]
        there_rates = [x["per_s"] for p in ps for x in p["partitions"] if x["side"] == "there"]
        out.append(dict(local=k[0], remote=k[1], seconds=[p["clear_s"] for p in ps], mean=statistics.mean(p["clear_s"] for p in ps),
                        per_s=statistics.mean(p["per_s"] for p in ps), ingest=statistics.mean(p.get("ingest_s") or 0 for p in ps),
                        here_share=statistics.mean(share(p["partitions"], "changes") for p in ps), cores=u("busy_cores"),
                        ingestor=u("ingestor_cpu_mean_pct"), ingestor_peak=max((p.get("usage") or {}).get("ingestor_cpu_peak_pct") or 0 for p in ps),
                        here_rate=statistics.median(here_rates) if here_rates else None,
                        there_rate=statistics.median(there_rates) if there_rates else None, runs=len(ps)))
    return out


def correct_rows(d):
    return [dict(spec=c["spec"], ok=c["ok"], offers=c["offers"]["in_tbo"], missing=c["offers"]["missing"] + c["hotels"]["missing"],
                 extra=c["offers"]["extra"] + c["hotels"]["extra"], wrong=c["offers"]["wrong"] + c["hotels"]["wrong"]) for c in (d or {}).get("correct", [])]


def time_bars(rows, title, subtitle, unit_note, path, data):
    fig, ax = P.new(title, subtitle, w=9.5, h=5.4)
    x = list(range(len(rows)))
    here = [r["mean"] * r["here_share"] for r in rows]
    there = [r["mean"] * (1 - r["here_share"]) for r in rows]
    ax.bar(x, here, color=P.BLUE, width=0.6, edgecolor="white", linewidth=2, label="share of the work done here")
    ax.bar(x, there, bottom=here, color=P.ORANGE, width=0.6, edgecolor="white", linewidth=2, label="share done on the other computer")
    for i, r in enumerate(rows):
        for s in r["seconds"]:
            ax.plot(i + 0.36, s, marker="o", ms=5, color=P.INK2, zorder=3)
        ax.annotate(f"{r['mean']:.1f} s", (i, r["mean"]), xytext=(0, 5), textcoords="offset points", ha="center", va="bottom", fontsize=11)
    ax.set_xticks(x)
    ax.set_xticklabels([name(r["local"], r["remote"]) for r in rows])
    ax.set_xlabel("workers")
    ax.set_ylabel("seconds")
    ax.set_ylim(0, max(max(r["seconds"]) for r in rows) * 1.22)
    ax.legend(loc="upper left")
    P.footer(fig, data, unit_note)
    P.save(fig, path)


def figures():
    md, bd = load("merge.json"), load("batch.json")
    mach = machine()
    meta = dict(machine=mach, started=(md or bd or {}).get("started", ""))
    other = (bd or md or {}).get("other_computer", {})
    two = (f"this computer + {other.get('name', 'the other computer')} (same model, Windows, Docker Desktop), over home Wi-Fi; "
           "each worker 4 threads; dots: each run")
    mr, br = merge_rows(md), batch_rows(bd)
    if mr:
        time_bars(mr, "Whole-database merge of 6 suppliers: one computer vs two",
                  "From pressing merge to every partition having applied every dump, from an empty TBO database. The bar is split by "
                  "the share of listings in the partitions held here (blue) and on the other computer (orange).",
                  two, HERE / "T1_merge_time.png", meta)
    if br:
        time_bars(br, "Batch backlog of 100,000 changes: one computer vs two",
                  "From the ingestor's first read to the last change saved (80% prices, 20% hotel changes). The bar is split by the share "
                  "of the changes in the partitions held here (blue) and on the other computer (orange).",
                  two, HERE / "T2_batch_time.png", meta)

        fig, ax = P.new("Batch backlog: changes saved per second",
                        "Higher is better. The labels give the single ingestor's CPU on this computer (average while it read the backlog; "
                        "100% = one hardware thread).", w=9.5, h=5.2)
        x = list(range(len(br)))
        ax.bar(x, [r["per_s"] for r in br], color=P.BLUE, width=0.6)
        for i, r in enumerate(br):
            ax.annotate(f"{r['per_s']:,.0f}/s\ningestor {r['ingestor']:.0f}%", (i, r["per_s"]), xytext=(0, 5), textcoords="offset points",
                        ha="center", va="bottom", fontsize=10)
        ax.set_xticks(x)
        ax.set_xticklabels([name(r["local"], r["remote"]) for r in br])
        ax.set_xlabel("workers")
        ax.set_ylabel("changes per second")
        P.thousands(ax)
        ax.set_ylim(0, max(r["per_s"] for r in br) * 1.25)
        P.footer(fig, meta, two)
        P.save(fig, HERE / "T3_batch_throughput.png")

    if mr or br:
        fig, axes = P.new("Cores busy on this computer",
                          "CPU used here by the workers, the ingestor, PostgreSQL and Kafka together, in hardware threads (16 in all). "
                          "Work moved to the other computer no longer competes here.", w=11, h=5.0, ncols=2)
        for ax, rows, t in ((axes[0], mr, "Whole-database merge"), (axes[1], br, "Batch backlog")):
            if not rows:
                ax.axis("off")
                continue
            x = list(range(len(rows)))
            ax.bar(x, [r["cores"] for r in rows], color=P.BLUE, width=0.6)
            for i, r in enumerate(rows):
                ax.annotate(f"{r['cores']:.1f}", (i, r["cores"]), xytext=(0, 4), textcoords="offset points", ha="center", va="bottom", fontsize=10)
            ax.axhline(16, color=P.REF, ls="--", lw=1.3)
            ax.text(len(rows) - 0.5, 16, "16 threads ", ha="right", va="bottom", color=P.INK2, fontsize=9.5)
            ax.set_xticks(x)
            ax.set_xticklabels([name(r["local"], r["remote"]) for r in rows], fontsize=9.5)
            ax.set_ylim(0, 18)
            ax.set_ylabel("cores busy here")
            ax.set_title(t, loc="left", fontsize=12)
        P.footer(fig, meta, two)
        P.save(fig, HERE / "T4_cores_here.png")

    if br and any(r["there_rate"] for r in br):
        mixed = [r for r in br if r["here_rate"] and r["there_rate"]]
        if mixed:
            fig, ax = P.new("Batch backlog: save rate per partition, here vs the other computer",
                            "Median over the partitions each side held: changes of that partition / time from the first read to its last save. "
                            "The other computer's workers reach Kafka and PostgreSQL over Wi-Fi.", w=9.5, h=5.0)
            x = list(range(len(mixed)))
            ax.bar([i - 0.17 for i in x], [r["here_rate"] for r in mixed], width=0.32, color=P.BLUE, label="partitions held here")
            ax.bar([i + 0.17 for i in x], [r["there_rate"] for r in mixed], width=0.32, color=P.ORANGE, label="partitions held there")
            for i, r in enumerate(mixed):
                ax.annotate(f"{r['here_rate']:,.0f}", (i - 0.17, r["here_rate"]), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=9.5)
                ax.annotate(f"{r['there_rate']:,.0f}", (i + 0.17, r["there_rate"]), xytext=(0, 3), textcoords="offset points", ha="center", va="bottom", fontsize=9.5)
            ax.set_xticks(x)
            ax.set_xticklabels([name(r["local"], r["remote"]) for r in mixed])
            ax.set_ylabel("changes per second, per partition")
            P.thousands(ax)
            ax.set_ylim(0, max(max(r["here_rate"], r["there_rate"]) for r in mixed) * 1.4)
            ax.legend(loc="upper center", ncol=2)
            P.footer(fig, meta, two)
            P.save(fig, HERE / "T5_partition_rate.png")
    return md, bd, mr, br, mach, other


def results_md():
    md, bd, mr, br, mach, other = figures()
    fps = sorted({f for r in mr for f in r["fingerprints"]})
    L = ["# Two computers: results", "",
         f"This computer: {mach['cpu']}, {mach['threads']} threads, {mach['ram_gb']} GB. Other computer: a second laptop of the same model, "
         f"Windows with Docker Desktop (WSL2: {round((other.get('info') or {}).get('memory', 0) / 2 ** 30, 1)} GB, {(other.get('info') or {}).get('cores', '?')} cores), "
         f"owner limit {((other.get('limits') or {}).get('max_workers'))} workers. Link: home Wi-Fi. Each worker runs 4 threads. "
         f"Runs: {(md or bd or {}).get('started', '')}.", ""]
    if mr:
        L += ["## Whole-database merge, 6 suppliers (A–F)", "", "| Workers | Merge time (s) | Share of listings there | Cores busy here | Ingestor CPU | Hotel F1 | Fingerprint |",
              "|---|---|---|---|---|---|---|"]
        for r in mr:
            L.append(f"| {name(r['local'], r['remote']).replace(chr(10), ' ')} | {r['mean']:.1f} ({', '.join(f'{s:.1f}' for s in r['seconds'])}) | "
                     f"{100 * (1 - r['here_share']):.0f}% | {r['cores']:.1f} | {r['ingestor']:.0f}% | {', '.join(map(str, sorted(set(r['f1']))))} | "
                     f"{', '.join(r['fingerprints'])} |")
        L += ["", f"Identical matching in every configuration: **{'yes' if len(fps) == 1 else 'NO (' + ', '.join(fps) + ')'}**.", ""]
    if br:
        L += ["## Batch backlog, 100,000 changes", "", "| Workers | Time to clear (s) | Changes/s | Ingestor part (s) | Share of changes there | Cores busy here | Ingestor CPU (mean / peak) | Per-partition rate here / there |",
              "|---|---|---|---|---|---|---|---|"]
        for r in br:
            f = lambda v: "–" if v is None else f"{v:,.0f}"
            rate = f"{f(r['here_rate'])} / {f(r['there_rate'])}"
            L.append(f"| {name(r['local'], r['remote']).replace(chr(10), ' ')} | {r['mean']:.1f} ({', '.join(f'{s:.1f}' for s in r['seconds'])}) | {r['per_s']:,.0f} | "
                     f"{r['ingest']:.1f} | {100 * (1 - r['here_share']):.0f}% | {r['cores']:.1f} | {r['ingestor']:.0f}% / {r['ingestor_peak']:.0f}% | {rate} |")
        cr = correct_rows(bd)
        L += ["", f"Correct after every measurement (TBO equals the load supplier, value by value): **{sum(c['ok'] for c in cr)} of {len(cr)}**.", ""]
    rj = (bd or {}).get("rejoin", []) + (md or {}).get("rejoin", [])
    if rj:
        inc = [r for r in rj if not r["complete"]]
        L += ["## Rejoining", "", f"Waits for both computers' workers to hold all partitions: {len(rj)}; longest {max(r['seconds'] for r in rj):.0f} s; "
              f"incomplete (the other computer's workers not all back within 60 s): {len(inc)}.", ""]
    ev = RES / "evaluate.txt"
    if ev.exists():
        lines = [x.rstrip() for x in ev.read_text().splitlines()]
        keep = [x for x in lines if x.startswith(("hotels", "room types", "tours")) or x.lstrip().startswith("supplier ")]
        oks = [x for x in lines if x.startswith(("ok ", "FAIL", "fail"))]
        L += ["## evaluate.py with 4 workers here and 4 there", "", "```"] + keep + ["```", "",
              f"Consistency checks: {sum(x.startswith('ok ') for x in oks)} of {len(oks)} ok.", ""]
    L += ["Figures: T1_merge_time.png, T2_batch_time.png, T3_batch_throughput.png, T4_cores_here.png, T5_partition_rate.png.", ""]
    (HERE / "Results.md").write_text("\n".join(L))


if __name__ == "__main__":
    results_md()
