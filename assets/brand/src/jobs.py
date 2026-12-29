"""Write the PNG export job list (and the social-preview page) for export.js.

    python3 jobs.py <brand_dir> <work_dir>   # brand_dir = assets/brand
"""
import json
import pathlib
import sys

B, W = (pathlib.Path(a).resolve() for a in sys.argv[1:3])
(B / "png").mkdir(parents=True, exist_ok=True)
W.mkdir(parents=True, exist_ok=True)
jobs = []
for v in ("color", "dark", "black", "white"):
    for h in (64, 128, 256, 512, 1024):
        jobs.append({"svg": str(B / f"svg/k7-icon-{v}.svg"), "out": str(B / f"png/k7-icon-{v}-{h}.png"), "h": h})
    for h in (64, 128, 256):
        jobs.append({"svg": str(B / f"svg/k7-horizontal-{v}.svg"), "out": str(B / f"png/k7-horizontal-{v}-{h}.png"), "h": h})
    for h in (256, 512):
        jobs.append({"svg": str(B / f"svg/k7-stacked-{v}.svg"), "out": str(B / f"png/k7-stacked-{v}-{h}.png"), "h": h})
for h in (64, 128, 180, 256, 512):
    jobs.append({"svg": str(B / "svg/k7-tile.svg"), "out": str(B / f"png/k7-tile-{h}.png"), "h": h})
for h in (16, 32, 48, 180, 192):
    jobs.append({"svg": str(B / "svg/k7-icon-color.svg"), "out": str(B / f"png/k7-favicon-{h}.png"), "h": h})

social = W / "social.html"
social.write_text(f"""<!doctype html><meta charset="utf-8"><body style="margin:0;width:1280px;height:640px;background:#0B1220;
display:flex;flex-direction:column;align-items:center;justify-content:center;gap:38px;font-family:Inter,sans-serif">
<img src="file://{B}/svg/k7-horizontal-dark.svg" style="height:190px">
<div style="color:#FFE4D6;font-size:40px;font-weight:600;letter-spacing:-0.5px">Self-hosted secure VM sandboxes for AI compute at scale.</div></body>""")
jobs.append({"html": str(social), "out": str(B / "png/k7-social-1280x640.png"), "w": 1280, "h": 640})
(W / "jobs.json").write_text(json.dumps(jobs))
print(f"{len(jobs)} jobs -> {W / 'jobs.json'}")
