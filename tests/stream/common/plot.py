"""One look for every figure (the same as tests/whole_db_merge): static PNGs, light background, thin marks, recessive grid,
dashed = reference. Ordered series (worker counts, rates) use one hue from light to dark; unordered ones the first categorical slots."""
import textwrap

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt   # noqa: E402
from matplotlib.ticker import FuncFormatter, LogLocator, NullLocator   # noqa: E402

BLUE, ORANGE, AQUA = "#257de0", "#f47230", "#00b894"     # categorical slots 1-3 (validated together)
SERIES = [BLUE, ORANGE, AQUA]
RAMP = ["#84b9f3", "#519ced", "#257de0", "#1b64be", "#0f4a96", "#0e3d7e"]   # blue 250 ... 700: light to dark, for ordered series
INK, INK2, GRID, REF, BAND = "#191919", "#666666", "#e6e6e6", "#8c8c8c", "#f0f0f0"
CRITICAL = "#dc3c3d"
FAST_THREADS = 12

plt.rcParams.update({
    "font.size": 12, "axes.titlesize": 15, "axes.labelsize": 12, "xtick.labelsize": 11, "ytick.labelsize": 11, "legend.fontsize": 11,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2, "text.color": INK,
    "axes.spines.top": False, "axes.spines.right": False, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8,
    "axes.axisbelow": True, "lines.linewidth": 2, "lines.markersize": 7, "legend.frameon": False, "figure.dpi": 150, "savefig.dpi": 150,
})


def ramp(n):
    """n steps of the blue ramp, light to dark, as far apart as possible (the darkest step only when 6 are needed)."""
    if n <= 1:
        return [RAMP[2]]
    steps = RAMP if n >= 6 else RAMP[:5]
    return [steps[round(i * (len(steps) - 1) / (n - 1))] for i in range(n)]


def new(title, subtitle=None, w=8.5, h=5.2, ncols=1):
    fig, axes = plt.subplots(1, ncols, figsize=(w, h))
    ax = axes if ncols == 1 else axes[0]
    if subtitle:
        subtitle = textwrap.fill(subtitle, int(w * 11.5))
    lines = subtitle.count("\n") + 1 if subtitle else 0
    fig.suptitle(title, x=0.01, ha="left", fontweight="bold", fontsize=15, y=0.985)
    if subtitle:
        fig.text(0.01, 0.985 - 0.055 * (5.2 / h), subtitle, color=INK2, fontsize=11, va="top", ha="left", linespacing=1.3)
    fig.head = 0.06 + 0.045 * lines * (5.2 / h)
    return fig, axes if ncols > 1 else ax


def log_y(ax, low=None):
    ax.set_yscale("log")
    ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5), numticks=12))
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: seconds(v)))
    ax.yaxis.set_minor_locator(NullLocator())
    if low:
        ax.set_ylim(bottom=low)


def log_x(ax, ticks):
    ax.set_xscale("log", base=2)
    ax.set_xticks(ticks)
    ax.set_xticklabels([f"{x:,.0f}" if x >= 1 else f"{x:g}" for x in ticks])
    ax.minorticks_off()


def seconds(v):
    if v is None:
        return "-"
    if v < 1:
        return f"{v * 1000:.3g} ms"
    return f"{v:.3g} s" if v < 1000 else f"{v:,.0f} s"


def footer(fig, data, extra=""):
    m = data.get("machine", {})
    text = f"{m.get('cpu') or 'unknown CPU'}, {m.get('threads')} threads, {m.get('ram_gb')} GB RAM · {data.get('started', '')[:10]}"
    if data.get("quick"):
        text += " · QUICK RUN (short steps)"
    if data.get("synthetic"):
        text += " · SIMULATED NUMBERS (figure check only)"
    if extra:
        text += " · " + extra
    text = textwrap.fill(text, int(fig.get_figwidth() * 14.5))
    fig.footer_lines = text.count("\n") + 1
    fig.text(0.01, 0.005, text, color=INK2, fontsize=8.5, ha="left", va="bottom")


def save(fig, path):
    path.parent.mkdir(parents=True, exist_ok=True)
    fig.tight_layout(rect=(0, 0.03 * getattr(fig, "footer_lines", 1), 1, 1 - getattr(fig, "head", 0.08)))
    fig.savefig(path)
    plt.close(fig)


def fast_core_mark(ax, xs, top=False):
    """Past 12 busy workers the machine has only its 4 slower E-cores left. top: the note at the top, where the lines are low."""
    if max(xs) <= FAST_THREADS:
        return
    hi = max(xs) * 1.25
    ax.axvspan(FAST_THREADS, hi, color=BAND, zorder=0, lw=0)
    ax.axvline(FAST_THREADS, color=REF, ls=":", lw=1.5, zorder=1)
    ax.set_xlim(right=hi)
    ax.text(FAST_THREADS, 0.98 if top else 0.02, " 12 fast threads\n used up", transform=ax.get_xaxis_transform(), color=INK2, fontsize=9.5,
            va="top" if top else "bottom", ha="left")


def label(ax, x, y, text, dx=6, dy=0, ha="left"):
    ax.annotate(text, (x, y), xytext=(dx, dy), textcoords="offset points", color=INK, fontsize=10, va="center", ha=ha,
                bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85))


def nothing(path, title, why):
    fig, ax = new(title)
    ax.axis("off")
    ax.text(0.5, 0.5, why, ha="center", va="center", color=INK2, transform=ax.transAxes)
    save(fig, path)


def ok(m):
    """Measurements that ran (not skipped, not failed)."""
    return [x for x in m if "error" not in x and "skipped" not in x]


def end_labels(ax, x, ys, texts, gap=15):
    """Labels at the right end of lines, pushed apart vertically (gap in points) so that none overlaps. Call after the scales and
    limits are set."""
    fig = ax.figure
    fig.canvas.draw()
    gap = gap * fig.dpi / 72
    px = [ax.transData.transform((x, y))[1] for y in ys]
    placed = {}
    last = None
    for i in sorted(range(len(ys)), key=lambda i: px[i]):
        y = px[i] if last is None or px[i] - last >= gap else last + gap
        placed[i], last = y, y
    for i, t in enumerate(texts):
        ax.annotate(t, (x, ys[i]), xytext=(7, (placed[i] - px[i]) * 72 / fig.dpi), textcoords="offset points", color=INK, fontsize=10,
                    va="center", ha="left", bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85))


def delay_axis(ax, values):
    """Log scale when the delays span more than 8x, else a plain scale from 0; ticks in ms or s either way."""
    v = [x for x in values if x and x > 0]
    if v and max(v) / min(v) > 8:
        log_y(ax)
    else:
        ax.set_ylim(0, (max(v) if v else 1) * 1.25)
        ax.yaxis.set_major_formatter(FuncFormatter(lambda x, _: seconds(x) if x > 0 else "0"))


def count_axis(ax, log=False):
    if log:
        ax.set_yscale("log")
        ax.yaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5), numticks=12))
        ax.yaxis.set_minor_locator(NullLocator())
    ax.yaxis.set_major_formatter(FuncFormatter(lambda v, _: f"{v:,.0f}" if v >= 1 else f"{v:g}"))


def log_x_seconds(ax):
    ax.set_xscale("log")
    ax.xaxis.set_major_locator(LogLocator(base=10, subs=(1, 2, 5), numticks=12))
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_major_formatter(FuncFormatter(lambda v, _: seconds(v)))
