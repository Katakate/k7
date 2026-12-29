"""Build the k7 brand kit: SVG masters (wordmark as outlines) per layout x variant."""
import math, sys, pathlib
from fontTools.ttLib import TTFont
from fontTools.pens.svgPathPen import SVGPathPen
from fontTools.pens.boundsPen import BoundsPen

OUT = pathlib.Path(sys.argv[1]); OUT.mkdir(parents=True, exist_ok=True)
FONT = "/usr/share/fonts/opentype/inter/InterDisplay-Bold.otf"
WORD, TRACK = "k7", -0.02          # tracking in em

INK, COPY = "#8A3412", "#EF672B"    # deep rust (outline), Katakate orange (shield)
VARIANTS = {                         # name: (ink, copy, word)
    "color": (INK, COPY, INK),       # on light backgrounds
    "dark":  ("#FFE4D6", "#F97316", "#FFE4D6"),  # color, for dark backgrounds
    "black": ("#111111", "#111111", "#111111"),
    "white": ("#FFFFFF", "#FFFFFF", "#FFFFFF"),
}

def _hept(cx, cy, r):
    """Regular heptagon, vertex up."""
    return [(cx + r * math.cos(math.radians(90 + k * 360 / 7)),
             cy - r * math.sin(math.radians(90 + k * 360 / 7))) for k in range(7)]

def _d(pts):
    return "M" + " L".join(f"{x:.2f} {y:.2f}" for x, y in pts) + "Z"

HEPT, HEPT_R, HEPT_W = (32, 33), 27, 4.5
SHIELD = "M32 15.5 L45.5 20.5 V31 C45.5 40 40 46 32 49.5 C24 46 18.5 40 18.5 31 V20.5 Z"
CUBE_C, CUBE_R = (32, 32.5), 8.2

def icon(ink, copy):
    """64x64 mark: a heptagon (outline) around a shield (filled) with a cube
    cut out of it: a sandboxed machine, kept safe. The cube is a real hole
    (SVG mask), so the mark works on any background and in one color."""
    cx, cy, r = *CUBE_C, CUBE_R
    cube = [(cx, cy - r), (cx + 0.866 * r, cy - 0.5 * r), (cx + 0.866 * r, cy + 0.5 * r),
            (cx, cy + r), (cx - 0.866 * r, cy + 0.5 * r), (cx - 0.866 * r, cy - 0.5 * r)]
    edges = (f"M{cx - 0.866 * r:.2f} {cy - 0.5 * r:.2f} L{cx} {cy} L{cx + 0.866 * r:.2f} {cy - 0.5 * r:.2f} "
             f"M{cx} {cy} V{cy + r:.2f}")
    m = 'maskUnits="userSpaceOnUse" x="0" y="0" width="64" height="64"'
    return (f'<defs><mask id="k7-cube" {m}><rect width="64" height="64" fill="#fff"/>'
            f'<path d="{_d(cube)}" fill="#000" stroke="#000" stroke-width="1.5" stroke-linejoin="round"/>'
            f'<path d="{edges}" fill="none" stroke="#fff" stroke-width="2.3" stroke-linejoin="round"/></mask></defs>'
            f'<path d="{_d(_hept(*HEPT, HEPT_R))}" fill="none" stroke="{ink}" stroke-width="{HEPT_W}" stroke-linejoin="round"/>'
            f'<path d="{SHIELD}" fill="{copy}" stroke="{copy}" stroke-width="2.5" stroke-linejoin="round" mask="url(#k7-cube)"/>')

_b = _hept(*HEPT, HEPT_R + HEPT_W / 2)
ICON_BOX = (min(x for x, _ in _b), min(y for _, y in _b),
            max(x for x, _ in _b), max(y for _, y in _b))  # visible bounds incl. strokes

font = TTFont(FONT); gs = font.getGlyphSet(); cmap = font.getBestCmap()
upm = font["head"].unitsPerEm
def wordmark():
    """Outlined glyph paths in font units (y up), plus their ink bounds."""
    x, parts, b = 0, [], [1e9, 1e9, -1e9, -1e9]
    for ch in WORD:
        g = cmap[ord(ch)]
        pen = SVGPathPen(gs); gs[g].draw(pen)
        bp = BoundsPen(gs); gs[g].draw(bp)
        if bp.bounds:
            x0, y0, x1, y1 = bp.bounds
            b = [min(b[0], x + x0), min(b[1], y0), max(b[2], x + x1), max(b[3], y1)]
        parts.append(f'<path transform="translate({x} 0)" d="{pen.getCommands()}"/>')
        x += gs[g].width + TRACK * upm
    return "".join(parts), b
WPATHS, WB = wordmark()

def word_group(color, x, y_base, cap_px):
    """Place the wordmark so its 'k' ascender height = cap_px, baseline at y_base."""
    s = cap_px / WB[3]
    return (f'<g fill="{color}" transform="translate({x - WB[0]*s:.3f} {y_base:.3f}) scale({s:.5f} {-s:.5f})">'
            f'{WPATHS}</g>'), (WB[2] - WB[0]) * s

def svg(w, h, body, title):
    return (f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {w:.2f} {h:.2f}" '
            f'width="{w:.0f}" height="{h:.0f}" role="img" aria-label="{title}"><title>{title}</title>{body}</svg>\n')

PAD = 6  # margin around the visible mark in every layout (viewBox units)
MX0, MY0, MX1, MY1 = ICON_BOX
MW, MH = MX1 - MX0, MY1 - MY0
for name, (ink, copy, word) in VARIANTS.items():
    # Icon: the full 64 grid, mark centered.
    (OUT / f"k7-icon-{name}.svg").write_text(svg(64, 64, icon(ink, copy), "k7"))

    # Horizontal: mark at left; wordmark ascender = 62% of mark height,
    # vertically centered on the mark; gap = 1/3 of mark height.
    cap = MH * 0.62
    gap = MH / 3
    x_word = PAD + MW + gap
    base = MY0 + (MH + cap) / 2
    wg, ww = word_group(word, x_word, base - MY0 + PAD, cap)
    W, H = x_word + ww + PAD, MH + 2 * PAD
    body = f'<g transform="translate({PAD - MX0} {PAD - MY0})">{icon(ink, copy)}</g>{wg}'
    (OUT / f"k7-horizontal-{name}.svg").write_text(svg(W, H, body, "k7"))

    # Stacked: mark on top, wordmark centered below, gap = 22% of mark height.
    cap_s = MH * 0.42
    _, ws = word_group(word, 0, 0, cap_s)
    W = max(MW, ws) + 2 * PAD
    y_word = PAD + MH + MH * 0.22 + cap_s
    wg, _ = word_group(word, (W - ws) / 2, y_word, cap_s)
    H = y_word + PAD
    body = f'<g transform="translate({(W - MW) / 2 - MX0:.3f} {PAD - MY0})">{icon(ink, copy)}</g>{wg}'
    (OUT / f"k7-stacked-{name}.svg").write_text(svg(W, H, body, "k7"))
# App-icon tile: the dark mark on a rounded dark square. For favicons, tab icons
# and avatars that must work on both light and dark backgrounds.
TILE_BG = "#0B1220"
ink, copy, _ = VARIANTS["dark"]
k = 0.78
(OUT / "k7-tile.svg").write_text(svg(64, 64,
    f'<rect width="64" height="64" rx="14" fill="{TILE_BG}"/>'
    f'<g transform="translate({32 - k * (ICON_BOX[0] + ICON_BOX[2]) / 2:.3f} {32 - k * (ICON_BOX[1] + ICON_BOX[3]) / 2:.3f}) scale({k})">'
    f'{icon(ink, copy)}</g>', "k7"))
print("ok", sorted(p.name for p in OUT.iterdir()))
