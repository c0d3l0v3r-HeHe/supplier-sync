"""One look for every figure: static PNGs, light background, thin marks, recessive grid, dashed = reference or estimate."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402
import textwrap   # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator   # noqa: E402

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"     # categorical slots 1-3 (validated together)
SERIES = [BLUE, ORANGE, AQUA]
INK, INK2, GRID, REF, BAND = "#191919", "#666666", "#e6e6e6", "#8c8c8c", "#f0f0f0"
FAST_THREADS = 12          # 6 P-cores x 2 threads on the test machine; the 4 E-cores are slower

plt.rcParams.update({
    "font.size": 12, "axes.titlesize": 15, "axes.labelsize": 12, "xtick.labelsize": 11, "ytick.labelsize": 11, "legend.fontsize": 11,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.axisbelow": True, "lines.linewidth": 2, "lines.markersize": 7, "legend.frameon": False, "figure.dpi": 150, "savefig.dpi": 150,
})


def new(title, subtitle=None, w=8.5, h=5.2):
    fig, ax = plt.subplots(figsize=(w, h))
    if subtitle:
        subtitle = textwrap.fill(subtitle, int(w * 11.5))
    lines = subtitle.count("\n") + 1 if subtitle else 0
    ax.set_title(title, loc="left", fontweight="bold", pad=10 + 17 * lines)
    if subtitle:
        ax.text(0, 1.02, subtitle, transform=ax.transAxes, color=INK2, fontsize=11, va="bottom", linespacing=1.3)
    return fig, ax


def plain_log_y(ax):
    """A log axis with ordinary numbers (2, 5, 10, 20 ...) rather than powers of ten."""
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5), numticks=9))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:g}" if v < 1000 else f"{v:,.0f}"))
    ax.yaxis.set_minor_locator(NullLocator())


def footer(fig, data, extra=""):
    m = data.get("machine", {})
    text = f"{m.get('cpu') or 'unknown CPU'}, {m.get('threads')} threads, {m.get('ram_gb')} GB RAM · {data.get('started', '')[:10]}"
    if data.get("quick"):
        text += " · QUICK RUN (small sizes, 1 run)"
    if extra:
        text += " · " + extra
    text = textwrap.fill(text, int(fig.get_figwidth() * 16))
    fig.footer_lines = text.count("\n") + 1
    fig.text(0.01, 0.005, text, color=INK2, fontsize=8.5, ha="left", va="bottom")


def save(fig, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout(rect=(0, 0.03 * getattr(fig, "footer_lines", 1), 1, 1))
    fig.savefig(path)
    plt.close(fig)


def workers_axis(ax, ws, log=True):
    if log:
        ax.set_xscale("log", base=2)
    ax.set_xticks(ws)
    ax.set_xticklabels([str(w) for w in ws])
    ax.minorticks_off() if log else None
    ax.set_xlabel("workers")


def fast_core_mark(ax, ws, label=True):
    """Past 12 busy workers the machine has only its 4 slower E-cores left."""
    hi = max(ws) * (1.25 if ax.get_xscale() == "log" else 1.04)
    if max(ws) <= FAST_THREADS:
        return
    ax.axvspan(FAST_THREADS, hi, color=BAND, zorder=0, lw=0)
    ax.axvline(FAST_THREADS, color=REF, ls=":", lw=1.5, zorder=1)
    ax.set_xlim(right=hi)
    if label:
        ax.text(FAST_THREADS, 0.98, " 12 fast threads\n used up", transform=ax.get_xaxis_transform(), color=INK2, fontsize=9.5, va="top", ha="left")


def end_label(ax, x, y, text, color, dy=0):
    ax.annotate(text, (x, y), xytext=(6, dy), textcoords="offset points", color=INK, fontsize=10, va="center",
                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.8))
    ax.plot([], [], color=color)


def nothing(path, title, why):
    fig, ax = new(title)
    ax.axis("off")
    ax.text(0.5, 0.5, why, ha="center", va="center", color=INK2, transform=ax.transAxes)
    save(fig, path)
