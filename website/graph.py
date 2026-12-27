"""A Pipeline drawn as an inline SVG: nodes in columns by their depth in the
graph, left to right, edges as curves from the middle of one box to the
middle of the next. No script, so the chart is in the page's HTML as built.

svg(pipeline) takes the Pipeline object (the parsed YAML) and returns the
<svg> element as a string. Colours come from the page's CSS variables.
"""
import html

W, H, GX, GY, PAD = 160, 58, 44, 22, 6


def layers(nodes, edges):
    """Each node's column: the longest path that leads to it."""
    preds = {n: [] for n in nodes}
    for a, b in edges:
        preds[b].append(a)
    depth = {}

    def d(n, seen=()):
        if n not in depth:
            if n in seen:
                raise ValueError("cycle at " + n)
            depth[n] = 1 + max((d(p, seen + (n,)) for p in preds[n]), default=-1)
        return depth[n]

    for n in nodes:
        d(n)
    cols = [[] for _ in range(max(depth.values()) + 1)]
    for n in nodes:  # the order of the spec within a column
        cols[depth[n]].append(n)
    return cols


def svg(pipeline, label=None):
    spec = pipeline["spec"]
    ids = [n["id"] for n in spec["nodes"]]
    what = {n["id"]: (n.get("rill") or n.get("image") or "") for n in spec["nodes"]}
    edges = [(e["from"].split(".")[0], e["to"]) for e in spec.get("edges", [])]
    cols = layers(ids, edges)
    rows = max(len(c) for c in cols)
    width = PAD * 2 + len(cols) * W + (len(cols) - 1) * GX
    height = PAD * 2 + rows * H + (rows - 1) * GY
    pos = {}
    for ci, col in enumerate(cols):
        top = PAD + (height - 2 * PAD - (len(col) * H + (len(col) - 1) * GY)) / 2
        for ri, n in enumerate(col):
            pos[n] = (PAD + ci * (W + GX), top + ri * (H + GY))
    out = ['<svg class="graph" viewBox="0 0 %d %d" width="%d" height="%d" role="img" aria-label="%s">'
           % (width, height, width, height, html.escape(label or "The pipeline's nodes and edges", quote=True))]
    for a, b in edges:
        x1, y1 = pos[a][0] + W, pos[a][1] + H / 2
        x2, y2 = pos[b][0], pos[b][1] + H / 2
        mx = (x1 + x2) / 2
        out.append('<path class="edge" d="M%.0f %.1f C%.0f %.1f %.0f %.1f %.0f %.1f"/>' % (x1, y1, mx, y1, mx, y2, x2, y2))
        out.append('<circle class="dot" cx="%.0f" cy="%.1f" r="3"/><circle class="dot" cx="%.0f" cy="%.1f" r="3"/>' % (x1, y1, x2, y2))
    for n in ids:
        x, y = pos[n]
        name, _, version = what[n].partition("@")
        out.append('<g><rect class="node" x="%.0f" y="%.1f" width="%d" height="%d" rx="10"/>' % (x, y, W, H)
                   + '<text class="id" x="%.0f" y="%.1f">%s</text>' % (x + 14, y + 24, html.escape(n))
                   + '<text class="rill" x="%.0f" y="%.1f">%s<tspan class="ver">%s</tspan></text></g>'
                   % (x + 14, y + 43, html.escape(name), html.escape("@" + version if version else "")))
    out.append("</svg>")
    return "".join(out)
