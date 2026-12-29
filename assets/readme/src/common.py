"""Shared page shell and SVG helpers for the k7d README diagrams."""
import base64, os
HEAD = '''<title>{title}</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Figtree:wght@400;500;600;700;800&family=JetBrains+Mono:wght@400;500;700&display=swap" rel="stylesheet">
<style>
:root{{color-scheme:light dark;--bg:light-dark(#ffffff,#0e1116);--ink:light-dark(#12151c,#e8ebf1);--mute:light-dark(#5a6270,#9aa3b2);--line:light-dark(#d8dce3,#2a303b);--plate:light-dark(#fbfcfd,#12161d);
--k:light-dark(#0a5cff,#5b93ff);--kf:light-dark(#dde8ff,#1a3266);--g:light-dark(#00a05a,#3cc985);--gf:light-dark(#e3f6ec,#0f2c20);--a:light-dark(#d97800,#ffb347);--af:light-dark(#fff1d9,#3a2a0c);
--t:light-dark(#0d8a80,#35c9bb);--tf:light-dark(#dff5f2,#0f2a28);--v:light-dark(#6d4aff,#a594ff);--vf:light-dark(#ece7ff,#241d4a);--r:light-dark(#d93036,#ff6b70);--rf:light-dark(#fde5e6,#3a1416);--x:light-dark(#8a919d,#6c7482);--xf:light-dark(#f1f2f4,#1a1e26)}}
:root[data-theme=light]{{color-scheme:light}}
:root[data-theme=dark]{{color-scheme:dark}}
*{{box-sizing:border-box;min-width:0}}
body{{margin:0;background:var(--bg);color:var(--ink);font:16px/1.5 Figtree,system-ui,sans-serif;overflow-x:clip}}
.band{{padding-block:clamp(22px,3vw,44px);padding-left:max(5vw,16px,env(safe-area-inset-left,0px));padding-right:max(5vw,16px,env(safe-area-inset-right,0px))}}
.wrap{{max-width:1180px;margin:0 auto}}
h1{{font-size:clamp(30px,4vw,44px);line-height:1.05;letter-spacing:-.02em;font-weight:800;margin:0 0 8px}}
.lede{{font-size:17px;color:var(--mute);margin:0}}
.plate{{background:var(--plate);border:1px solid var(--line);border-radius:14px;padding:clamp(10px,2vw,22px);margin-top:16px}}
svg text{{font-family:Figtree,system-ui,sans-serif}}
.fig svg{{width:100%;height:auto;display:block}}
.k{{font-family:"JetBrains Mono",ui-monospace,monospace}}
.foot{{font-size:13.5px;color:var(--mute);margin:12px 0 0}}
</style>
'''

def page(title, search, h1, lede, svg, foot='', sid='fig'):
    lede_html = f'<p class="lede">{lede}</p>' if lede else ''
    foot_html = f'<p class="foot">{foot}</p>' if foot else ''
    return HEAD.format(title=title, search=search) + f'''
<section class="band" id="{sid}"><div class="wrap">
<h1>{h1}</h1>{lede_html}
<div class="plate"><div class="fig">{svg}</div>{foot_html}</div>
</div></section>
'''

def defs(colors):
    return '<defs>' + ''.join(
        f'<marker id="m{c}" viewBox="0 0 10 10" refX="8" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M0 0L10 5L0 10z" fill="var(--{c})"/></marker>'
        for c in colors) + '</defs>'

def pill(x, y, t, c, anchor='start', fill='var(--bg)'):
    w = len(t) * 8.1 + 22
    if anchor == 'middle': x -= w / 2
    if anchor == 'end': x -= w
    return (f'<rect x="{x:.1f}" y="{y}" width="{w:.1f}" height="26" rx="13" fill="{fill}" stroke="{c}" stroke-width="1.8"/>'
            f'<text x="{x + w / 2:.1f}" y="{y + 17.5}" text-anchor="middle" font-size="13.5" font-weight="700" fill="{c}" class="k">{t}</text>'), w

def pills(x, y, items, c, gap=8):
    o = ''
    for t in items:
        s, w = pill(x, y, t, c)
        o += s; x += w + gap
    return o

def num(x, y, n, c, r=13):
    return f'<circle cx="{x}" cy="{y}" r="{r}" fill="{c}"/><text x="{x}" y="{y + 5}" text-anchor="middle" font-size="14" font-weight="800" fill="#fff">{n}</text>'

def text(x, y, t, size=15, weight=800, c='var(--ink)', anchor='start', mono=False, halo=False):
    cls = ' class="k"' if mono else ''
    h = ' paint-order="stroke" stroke="var(--plate)" stroke-width="6" stroke-linejoin="round"' if halo else ''
    return f'<text x="{x}" y="{y}" text-anchor="{anchor}" font-size="{size}" font-weight="{weight}" fill="{c}"{cls}{h}>{t}</text>'

def box(x, y, w, h, c, fill, rx=11, sw=2.5, dash=''):
    d = f' stroke-dasharray="{dash}"' if dash else ''
    return f'<rect x="{x}" y="{y}" width="{w}" height="{h}" rx="{rx}" fill="{fill}" stroke="{c}" stroke-width="{sw}"{d}/>'

def line(x1, y1, x2, y2, c, w=2.5, dash='', mk='', op=1):
    d = f' stroke-dasharray="{dash}"' if dash else ''
    m = f' marker-end="url(#m{mk})"' if mk else ''
    return f'<line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" stroke="{c}" stroke-width="{w}"{d}{m} opacity="{op}" stroke-linecap="round"/>'

def path(d, c, w=2.5, dash='', mk='', fill='none'):
    ds = f' stroke-dasharray="{dash}"' if dash else ''
    m = f' marker-end="url(#m{mk})"' if mk else ''
    return f'<path d="{d}" fill="{fill}" stroke="{c}" stroke-width="{w}"{ds}{m} stroke-linecap="round" stroke-linejoin="round"/>'

def cell(x, y, s, k):
    st = {'b': 'fill="var(--kf)" stroke="var(--k)"', 'j': 'fill="var(--v)" stroke="var(--v)"',
          'r': 'fill="var(--r)" stroke="var(--r)"', 'o': 'fill="none" stroke="var(--x)" stroke-dasharray="3 3"',
          'a': 'fill="var(--a)" stroke="var(--a)"', 'g': 'fill="var(--g)" stroke="var(--g)"'}[k]
    return f'<rect x="{x}" y="{y}" width="{s}" height="{s}" rx="3" stroke-width="1.8" {st}/>'

LOGOS = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'logos')

def logo(name, x, y, size, plate=None, shape='rect'):
    """An official project mark as a data: URI, fitted in a size x size square at (x, y).
    plate='light' puts it on a white plate, plate='dark' on a dark one; the mark is never recolored."""
    data = base64.b64encode(open(os.path.join(LOGOS, name + '.svg'), 'rb').read()).decode()
    s, inset = '', 0
    if plate:
        fill = '#ffffff' if plate == 'light' else '#1b2230'
        rx = size / 2 if shape == 'circle' else size * 0.26
        s = f'<rect x="{x}" y="{y}" width="{size}" height="{size}" rx="{rx:.1f}" fill="{fill}"/>'
        inset = size * (0.2 if shape == 'circle' else 0.14)
    m = size - 2 * inset
    return s + f'<image x="{x + inset:.1f}" y="{y + inset:.1f}" width="{m:.1f}" height="{m:.1f}" href="data:image/svg+xml;base64,{data}"/>'

def logo_pill(x, y, t, c, name, plate=None, fill='var(--bg)'):
    """A pill with a project mark in a 22 px chip at its left end."""
    w = len(t) * 8.1 + 22 + 24
    return (f'<rect x="{x:.1f}" y="{y}" width="{w:.1f}" height="26" rx="13" fill="{fill}" stroke="{c}" stroke-width="1.8"/>'
            + logo(name, x + 3, y + 2, 22, plate, 'circle')
            + f'<text x="{x + 24 + (w - 24) / 2:.1f}" y="{y + 17.5}" text-anchor="middle" font-size="13.5" font-weight="700" fill="{c}" class="k">{t}</text>'), w
