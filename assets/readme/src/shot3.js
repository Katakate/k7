const {chromium}=require('playwright');const fs=require('fs');
(async()=>{const [dir,sel,name]=process.argv.slice(2);const b=await chromium.launch();
fs.writeFileSync(dir+'/_full.html',`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"></head><body>${fs.readFileSync(dir+'/index.html','utf8')}</body></html>`);
for(const [w,t] of [[1240,'check'],[400,'phone']]){const p=await b.newPage({viewport:{width:w,height:900}});const e=[];p.on('pageerror',x=>e.push(x.message));await p.goto('file://'+dir+'/_full.html');await p.waitForTimeout(1200);await p.screenshot({path:`${dir}/_${t}.png`,fullPage:true});console.log(t,e,await p.evaluate(()=>document.documentElement.scrollWidth));}
const p=await b.newPage({viewport:{width:1240,height:900},deviceScaleFactor:2});await p.goto('file://'+dir+'/_full.html');await p.waitForTimeout(1200);
for(const t of ['light','dark']){await p.evaluate(t=>document.documentElement.dataset.theme=t,t);await p.waitForTimeout(250);await (await p.$(sel)).screenshot({path:`${dir}/${name}-${t}.png`});}
await b.close();})();
