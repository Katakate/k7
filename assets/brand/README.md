# k7 brand

![k7](png/k7-horizontal-color-128.png)

## The mark

A heptagon outline around a shield, with a cube cut out of the shield: a
sandboxed machine, kept safe. The heptagon is the Katakate family shape
(k7d uses the same outline); the shield carries over from k7's earlier
logo. The cube is a real cut-out (SVG mask), so the mark works on any
background and in one color. Geometry lives in `icon()` in
`src/build.py` (`HEPT*`, `SHIELD`, `CUBE*`).

## Files

| Layout | Use it for | SVG (master) | PNG |
|---|---|---|---|
| Icon | favicons, avatars, small spaces, the CNCF landscape | `svg/k7-icon-*.svg` | `png/k7-icon-*-{64,128,256,512,1024}.png` |
| Horizontal | README headers, docs navbar, slides | `svg/k7-horizontal-*.svg` | `png/k7-horizontal-*-{64,128,256}.png` (height) |
| Stacked | square-ish spaces, stickers, title slides | `svg/k7-stacked-*.svg` | `png/k7-stacked-*-{256,512}.png` (height) |
| Tile (app icon) | favicons, tab icons and avatars that must work on light **and** dark backgrounds (docs site, GitHub org) | `svg/k7-tile.svg` | `png/k7-tile-{64,128,180,256,512}.png` |
| Favicon | browsers, docs site | `svg/k7-icon-color.svg` | `k7-favicon.ico` (16/32/48), `png/k7-favicon-{16,32,48,180,192}.png` |
| Social preview | GitHub repository social image (Settings → Social preview) | — | `png/k7-social-1280x640.png` |

Variants (`*` above):

| Variant | Background | Colors |
|---|---|---|
| `color` | light | outline `#8A3412`, shield `#EF672B`, wordmark `#8A3412` |
| `dark` | dark (e.g. `#0B1220`) | outline `#FFE4D6`, shield `#F97316`, wordmark `#FFE4D6` |
| `black` | light, one-color print | `#111111` |
| `white` | dark, one-color print | `#FFFFFF` |

All SVGs are flat vector: no gradients, no effects, no embedded images,
and the wordmark is converted to outlines, so nothing depends on an
installed font.

## Rules

- **Clear space:** at least the cube's width on every side.
- **Minimum size:** icon 16 px; horizontal lockup 24 px tall.
- **Do not** recolor outside the four variants, add glow, shadows,
  gradients or outlines, rotate or stretch it, put the wordmark inside the
  icon, or place it on a busy photo.
- **Family:** k7 is orange; k7d (its own `assets/brand/` kit) is
  emerald and teal, with the same heptagon outline, wordmark font and tile
  background. Do not mix the two palettes in one mark.

## Typography

Wordmark: **Inter Display Bold**, tracking −2%, outlined. Inter is by
Rasmus Andersson and licensed under the SIL Open Font License 1.1; the
outlined glyphs are used as artwork. Use Inter for any text set next to
the logo.

## Regenerate

```bash
# fonttools pinned; Playwright and Chromium as in the dev container; ImageMagick for the .ico
python3 -m venv /tmp/k7-brand && /tmp/k7-brand/bin/pip install fonttools==4.55.3
/tmp/k7-brand/bin/python src/build.py svg          # SVG masters (needs InterDisplay-Bold.otf)
python3 src/jobs.py . /tmp/k7-brand-work          # PNG job list + social page
node src/export.js /tmp/k7-brand-work/jobs.json   # PNGs (fails loudly if an image does not load)
cd png && convert k7-favicon-16.png k7-favicon-32.png k7-favicon-48.png ../k7-favicon.ico
```

`src/build.py` reads `/usr/share/fonts/opentype/inter/InterDisplay-Bold.otf`;
edit `FONT` if Inter lives elsewhere. The geometry of the mark is in
`icon()` in the same file.
