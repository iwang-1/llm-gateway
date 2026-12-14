"""Draw the README figures from committed data, standard library only: python -m scripts.figures
docs/failover.json -> docs/failover.svg, docs/loadtest/results.json -> docs/loadtest/results.svg."""
import json
from html import escape
from pathlib import Path

DOCS = Path(__file__).parent.parent / "docs"
INK, MUTED, GRID, BLUE, GOOD, BAD = "#0b0b0b", "#52514e", "#e1e0d9", "#2a78d6", "#0ca30c", "#d03b3b"


def text(x, y, s, size=13, color=INK, anchor="start", weight=400):
    return (f'<text x="{x}" y="{y}" font-size="{size}" fill="{color}" text-anchor="{anchor}" '
            f'font-weight="{weight}">{escape(str(s))}</text>')


def svg(w, h, label, body):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" '
            f'aria-label="{escape(label)}" font-family="system-ui,-apple-system,Segoe UI,sans-serif">\n'
            f'<rect width="{w}" height="{h}" rx="8" fill="#fcfcfb" stroke="{GRID}"/>\n' + "\n".join(body) + "\n</svg>\n")


def mark(kind, x, y):
    if kind == "ok":
        return f'<circle cx="{x}" cy="{y}" r="8" fill="{GOOD}"/>'
    if kind == "failed":
        return f'<path d="M{x-7} {y-7}l14 14M{x+7} {y-7}l-14 14" stroke="{BAD}" stroke-width="3.5" fill="none"/>'
    return f'<circle cx="{x}" cy="{y}" r="7" fill="none" stroke="{MUTED}" stroke-width="1.5" stroke-dasharray="3 2.5"/>'


def failover(data):
    rows, left, step = data["requests"], 130, 46
    x = lambda i: left + step * i + step / 2
    w, ys = left + step * len(rows) + 20, {"gpt-primary": 112, "gpt-backup": 154}
    ok = sum(r["client_status"] == 200 for r in rows)
    out = [text(20, 28, f"One recorded run: {ok} of {len(rows)} requests answered", 16, weight=600),
           text(20, 48, f"Breaker opens after {data['breaker_threshold']} failures and probes again after "
                        f"{data['breaker_cooldown_s']} s. Fake upstream, one request at a time.", 12, MUTED)]
    phases = {}
    for i, r in enumerate(rows):
        phases.setdefault(r["phase"], []).append(i)
    for n, (name, idx) in enumerate(phases.items()):
        x0, width = left + step * idx[0], step * len(idx)
        if n % 2:
            out.append(f'<rect x="{x0}" y="66" width="{width}" height="140" fill="#f0efec"/>')
        out.append(text(x0 + width / 2, 82, name, 12, MUTED, "middle", 600))
    for model, y in ys.items():
        out += [text(20, y + 4, model), f'<path d="M{left} {y}H{w-20}" stroke="{GRID}"/>']
    out.append(text(20, 194, "request", 12, MUTED))
    for i, r in enumerate(rows):
        calls = dict(r["upstream_calls"])
        for model, y in ys.items():
            if model in calls:
                out.append(mark("ok" if calls[model] == 200 else "failed", x(i), y))
        if "gpt-primary" not in calls:
            out.append(mark("skipped", x(i), ys["gpt-primary"]))
        out.append(text(x(i), 194, r["request"], 12, MUTED, "middle"))
    for lx, kind, label in ((20, "ok", "200 OK"), (120, "failed", "503 from upstream"), (290, "skipped", "skipped, breaker open")):
        out += [mark(kind, lx + 8, 232), text(lx + 24, 236, label, 12, MUTED)]
    return svg(w, 256, f"Failover timeline: {ok} of {len(rows)} requests answered while the primary model failed and recovered", out)


def results(data):
    rows, top = data["results"], 92
    panels = (("Client error rate", 250, lambda r: r["median"]["error_rate"] * 100, lambda v: f"{v:.1f}%"),
              ("Upstream calls", 590, lambda r: r["median"]["upstream_calls_total"], lambda v: f"{v:,.0f}"))
    meta = data["meta"]
    out = [text(20, 28, f"Load test: {meta['requests']:,} requests per scenario", 16, weight=600),
           text(20, 48, "Primary model fails 25% of calls (100% in the last two rows). Median of "
                        f"{meta['repeats']} runs, fake upstream, recorded {meta['date']}.", 12, MUTED)]
    for j, r in enumerate(rows):
        out.append(text(238, top + 30 * j + 4, r["scenario"].replace(" (no fallback, no cache)", ""), 12, anchor="end"))
    for title, x0, value, fmt in panels:
        peak = max(map(value, rows))
        out += [text(x0, 74, title, 12, MUTED, weight=600), f'<path d="M{x0} 80V{top + 30 * len(rows) - 14}" stroke="{GRID}"/>']
        for j, r in enumerate(rows):
            v, y = value(r), top + 30 * j - 8
            n = 240 * v / peak if peak else 0
            if n:
                out.append(f'<path d="M{x0} {y}h{n-4:.1f}q4 0 4 4v8q0 4 -4 4h{4-n:.1f}z" fill="{BLUE}"/>')
            out.append(text(f"{x0 + n + 6:.1f}", y + 12, fmt(v), 12))
    return svg(900, top + 30 * len(rows), "Bar chart of client error rate and upstream calls for each load test scenario", out)


FIGURES = (("failover.json", "failover.svg", failover), ("loadtest/results.json", "loadtest/results.svg", results))

if __name__ == "__main__":
    for source, target, draw in FIGURES:
        (DOCS / target).write_text(draw(json.loads((DOCS / source).read_text())))
        print(f"wrote docs/{target}")
