"""One look for every figure, the same as the whole-database tests: static PNGs, light background, thin marks, recessive grid,
dashed = a reference (ideal, floor, limit). Categorical colours in fixed order (validated default palette)."""
import textwrap

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator   # noqa: E402

BLUE, ORANGE, AQUA, YELLOW, MAGENTA = "#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac"
SERIES = [BLUE, ORANGE, AQUA, YELLOW, MAGENTA]       # adjacent-pair validated order; lines get direct labels too
GOOD, BAD = "#008a17", "#ec4647"                     # kept up / fell behind, always with a text label
INK, INK2, GRID, REF, BAND = "#191919", "#666666", "#e6e6e6", "#8c8c8c", "#f0f0f0"
FAST_THREADS = 12                                    # 6 P-cores x 2 threads on the test machine; the 4 E-cores are slower

plt.rcParams.update({
    "font.size": 12, "axes.titlesize": 15, "axes.labelsize": 12, "xtick.labelsize": 11, "ytick.labelsize": 11, "legend.fontsize": 11,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.axisbelow": True, "lines.linewidth": 2, "lines.markersize": 7, "legend.frameon": False, "figure.dpi": 150, "savefig.dpi": 150,
})


def new(title, subtitle=None, w=8.5, h=5.2, ncols=1):
    fig, axes = plt.subplots(1, ncols, figsize=(w, h))
    ax = axes if ncols == 1 else axes[0]
    fig._head = [fig.text(0.01, 0.985, title, fontweight="bold", fontsize=15, va="top", ha="left")]
    if subtitle:
        fig.canvas.draw()
        y = fig._head[0].get_window_extent().y0 / fig.bbox.height - 0.012
        fig._head.append(fig.text(0.01, y, textwrap.fill(subtitle, int(w * 11.5)), color=INK2, fontsize=11, va="top", ha="left", linespacing=1.3))
    return fig, axes


def plain_log(ax, axis="y"):
    """A log axis with ordinary numbers (2, 5, 10, 20 ...) rather than powers of ten."""
    a = ax.yaxis if axis == "y" else ax.xaxis
    (ax.set_yscale if axis == "y" else ax.set_xscale)("log")
    a.set_major_locator(LogLocator(base=10, subs=(1, 2, 5)))
    a.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}" if v < 1000 else f"{v:,.0f}"))
    a.set_minor_locator(NullLocator())


def thousands(ax, axis="y"):
    (ax.yaxis if axis == "y" else ax.xaxis).set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}"))


def footer(fig, data, extra=""):
    m = data.get("machine", {})
    text = f"{m.get('cpu') or 'unknown CPU'}, {m.get('threads')} threads, {m.get('ram_gb')} GB RAM · {data.get('started', '')[:10]}"
    if data.get("quick"):
        text += " · QUICK RUN (small sizes, short steps)"
    if data.get("synthetic"):
        text += " · SIMULATED NUMBERS (layout check only)"
    if extra:
        text += " · " + extra
    fig._foot = fig.text(0.01, 0.008, textwrap.fill(text, int(fig.get_figwidth() * 14.5)), color=INK2, fontsize=8.5, ha="left", va="bottom")


def save(fig, path):
    """Tight layout between the measured heading and footer, so nothing overlaps and no space is wasted."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.canvas.draw()
    H = fig.bbox.height
    top = min(t.get_window_extent().y0 for t in fig._head) / H - 0.015
    foot = getattr(fig, "_foot", None)
    bottom = foot.get_window_extent().y1 / H + 0.01 if foot else 0.0
    fig.tight_layout(rect=(0, bottom, 1, top))
    fig.savefig(path)
    plt.close(fig)


def workers_axis(ax, ws, log=True):
    if log:
        ax.set_xscale("log", base=2)
    ax.set_xticks(ws)
    ax.set_xticklabels([str(w) for w in ws])
    ax.minorticks_off()
    ax.set_xlabel("workers")


def fast_core_mark(ax, ws, label=True):
    """Past 12 busy workers the machine has only its 4 slower E-cores left."""
    if max(ws) <= FAST_THREADS:
        return
    hi = max(ws) * (1.25 if ax.get_xscale() == "log" else 1.04)
    ax.axvspan(FAST_THREADS, hi, color=BAND, zorder=0, lw=0)
    ax.axvline(FAST_THREADS, color=REF, ls=":", lw=1.5, zorder=1)
    ax.set_xlim(right=hi)
    if label:
        ax.text(FAST_THREADS, 0.98, " 12 fast threads\n used up", transform=ax.get_xaxis_transform(), color=INK2, fontsize=9.5, va="top", ha="left")


def label(ax, x, y, text, dx=6, dy=0, ha="left"):
    ax.annotate(text, (x, y), xytext=(dx, dy), textcoords="offset points", color=INK, fontsize=10, va="center", ha=ha,
                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85))


def nothing(path, title, why):
    fig, ax = new(title)
    ax.axis("off")
    ax.text(0.5, 0.5, why, ha="center", va="center", color=INK2, transform=ax.transAxes)
    save(fig, path)
