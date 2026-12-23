"""A power law through measured points (time = a * size^b), fitted on logarithms, for the dashed estimates."""
import math


def power(xs, ys):
    """(a, b, r2) for y = a * x^b. With one point, b = 1."""
    pts = [(math.log(x), math.log(y)) for x, y in zip(xs, ys) if x > 0 and y and y > 0]
    if not pts:
        return None
    if len(pts) == 1:
        return math.exp(pts[0][1] - pts[0][0]), 1.0, None
    mx, my = sum(p[0] for p in pts) / len(pts), sum(p[1] for p in pts) / len(pts)
    sxx = sum((p[0] - mx) ** 2 for p in pts)
    b = sum((p[0] - mx) * (p[1] - my) for p in pts) / sxx if sxx else 1.0
    a = math.exp(my - b * mx)
    ss = sum((p[1] - my) ** 2 for p in pts)
    r2 = 1 - sum((p[1] - (math.log(a) + b * p[0])) ** 2 for p in pts) / ss if ss else None
    return a, b, r2


def at(f, x):
    return f[0] * x ** f[1]


def clipped(f, lo, hi):
    """The same curve through the last point, with its slope kept within lo..hi (for budgets: a 2-point fit can be wild)."""
    a, b, r2 = f
    return a, min(max(b, lo), hi), r2


def human(seconds):
    if seconds < 10:
        return f"{seconds:.1f} s"
    if seconds < 90:
        return f"{seconds:.0f} s"
    if seconds < 600:
        return f"{seconds / 60:.1f} min"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min"
    if seconds < 172800:
        return f"{seconds / 3600:.1f} h"
    if seconds < 2 * 365 * 86400:
        return f"{seconds / 86400:.0f} days"
    return f"{seconds / (365 * 86400):.0f} years"


def human_mb(mb):
    return f"{mb:.0f} MB" if mb < 1024 else (f"{mb / 1024:.1f} GB" if mb < 1024 ** 2 else f"{mb / 1024 ** 2:.1f} TB")
