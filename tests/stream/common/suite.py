"""What the test scripts share: building a measurement, the world sizes, and a few figure pieces."""
import numpy as np

from . import gen, plot, point
from .session import SESSION

H_MAIN = dict(full=200, quick=40)        # hotels per test city in the main world (x16 cities; offers: x4)


def part(code, rate, seconds, hotel_share=0.2, cities=None):
    return dict(code=code, at=gen.steady(max(1, int(rate * seconds)), rate), hotel_share=hotel_share, cities=cities)


def steady_spec(label, code, rate, seconds, workers=16, hotel_share=0.2, cities=None, **k):
    return dict(label=label, parts=[part(code, rate, seconds, hotel_share, cities)], workers=workers, release_s=seconds, rate=rate, **k)


def measure(spec):
    keys = ("parts", "workers", "every", "drops", "half", "restart_at", "cap_s", "exact")
    return point.run({k: spec[k] for k in keys if k in spec})


def max_steady():
    """The highest rate one supplier kept up with in the rate test of this session (None if it has not run)."""
    return SESSION.__dict__.get("max_steady")


def ok(data):
    return plot.ok(data.get("measurements", []))


def bars(ax, groups, series, values, colors=None, fmt=plot.seconds):
    """Grouped vertical bars: groups on x, one bar per series in each; values[series][group]. Labels on top of each bar."""
    colors = colors or plot.SERIES
    n = len(series)
    w = 0.8 / n
    x = np.arange(len(groups))
    for i, s in enumerate(series):
        v = [values[s][g] if values[s][g] is not None else np.nan for g in groups]
        b = ax.bar(x - 0.4 + w * (i + 0.5), v, w * 0.92, color=colors[i], label=s, zorder=2)
        for r, val in zip(b, v):
            if not np.isnan(val):
                ax.annotate(fmt(val), (r.get_x() + r.get_width() / 2, r.get_height()), xytext=(0, 3), textcoords="offset points",
                            ha="center", va="bottom", fontsize=9.5, color=plot.INK)
    ax.set_xticks(x)
    ax.set_xticklabels(groups)
    ax.grid(axis="x", visible=False)
    top = max((values[s][g] or 0) for s in series for g in groups)
    ax.set_ylim(0, (top or 1) * 1.18)
    if fmt is plot.seconds:
        ax.yaxis.set_major_formatter(plot.FuncFormatter(lambda v, _: plot.seconds(v) if v > 0 else "0"))
    if n > 1:
        ax.legend(loc="lower left", bbox_to_anchor=(0, 1.0), ncol=n, fontsize=10, handlelength=1.2)
