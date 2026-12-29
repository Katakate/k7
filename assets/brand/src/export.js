// export.js <jobs.json>: each job {svg, out, h} renders the SVG at height h (transparent bg),
// or {html, out, w, h} renders an HTML page at w x h.
const { chromium } = require('playwright');
const fs = require('fs');
(async () => {
  const jobs = JSON.parse(fs.readFileSync(process.argv[2], 'utf8'));
  const b = await chromium.launch();
  for (const j of jobs) {
    const p = await b.newPage({ deviceScaleFactor: 1, viewport: { width: j.w || 4000, height: j.h + 10 } });
    if (j.html) { await p.goto('file://' + j.html); await p.screenshot({ path: j.out, clip: { x: 0, y: 0, width: j.w, height: j.h } }); }
    else {
      const wrap = j.out + '.html';
      fs.writeFileSync(wrap, `<html><body style="margin:0;background:transparent"><img id="i" src="file://${j.svg}" style="height:${j.h}px;display:block"></body></html>`);
      await p.goto('file://' + wrap);
      await p.waitForFunction(() => document.getElementById('i').complete);
      const ok = await p.evaluate(() => document.getElementById('i').naturalWidth > 0);
      if (!ok) throw new Error('image failed to load: ' + j.svg);
      await (await p.$('#i')).screenshot({ path: j.out, omitBackground: true });
      fs.unlinkSync(wrap);
    }
    await p.close();
  }
  await b.close();
})();
