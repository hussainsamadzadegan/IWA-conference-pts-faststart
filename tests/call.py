import burst
from playwright.sync_api import sync_playwright
import os,subprocess,time,sys,collections,statistics,math
from pathlib import Path
B=Path(sys.argv[1]);room='test'+str(int(time.time()))
with sync_playwright() as pw:
 br=pw.chromium.launch(executable_path=str(B/'chrome-headless-shell-linux64/chrome-headless-shell'),args=['--no-sandbox','--use-fake-device-for-media-stream','--use-fake-ui-for-media-stream','--autoplay-policy=no-user-gesture-required','--disable-background-timer-throttling'])
 page=br.new_page()
 page.on('pageerror',lambda e: print(e))
 page.add_init_script("""window.metrics={};window.addMetric=(k,t)=>{(metrics[k]??=[]).push(t)};
 const orig=CanvasRenderingContext2D.prototype.drawImage;
 CanvasRenderingContext2D.prototype.drawImage=function(...args){const result=orig.apply(this,args);if(this.canvas.isConnected)addMetric(this.canvas.nextElementSibling.textContent+'-V',performance.now());return result};
 const play=AudioBufferSourceNode.prototype.start;
 AudioBufferSourceNode.prototype.start=function(at,...args){play.call(this,at,...args);addMetric(this.peer+'-A',at*1000);addMetric(this.peer+'-gap',(at+this.buffer.duration)*1000)};""")
 # Label only, keep original media logic.
 page.route('**/app.js',lambda route:route.fulfill(response=(r:=route.fetch()),body=r.text().replace('src.buffer=buf','src.peer=key.split("|")[1];src.buffer=buf')))
 page.goto('http://127.0.0.1:38090/')
 page.fill('#room',room);page.click('#join');page.wait_for_function('document.querySelector("#status").textContent.startsWith("In ")',timeout=20000)
 procs=[]
 try:
  for name,cmd in [('Desktop',[str(B/'desktop'),'127.0.0.1:'+burst.start(),room,'Desktop','--test']),('Android',[str(B/'android'),'127.0.0.1:49092',room])]:
   procs.append(subprocess.Popen(cmd,stdout=open(B/(name+'.log'),'w'),stderr=subprocess.STDOUT,env=dict(os.environ,CONFERENCE_HEADLESS='1')))
  page.wait_for_timeout(30000)
  data=page.evaluate('metrics');(B/'browser-metrics.json').write_text(__import__('json').dumps(data));print(page.locator('#details').inner_text())
 finally:
  for p in procs:p.terminate();p.wait()
  br.close()
 for receiver in ['Desktop','Android','Chrome']:
  d=collections.defaultdict(list)
  if receiver=='Chrome': d.update(data)
  else:
   for line in (B/(receiver+'.log')).read_text().replace(chr(92)+"n",chr(10)).splitlines():
    if line.startswith('SAMPLE '):
     _,k,t,ts=line.split()[:4];d[k].append(int(t)/1000)
  for sender in ['Desktop','Android','Chrome']:
   if sender==receiver:continue
   for kind in ['V','A']:
    k=sender+'-'+kind;a=d[k]
    if len(a)<10:print('MISSING',receiver,k);continue
    ix=next((i for i,t in enumerate(a) if t>a[0]+2000),0)
    gaps=sorted(y-x for x,y in zip(a[ix:],a[ix+1:]))
    print('%s <- %s n=%d span=%.1fs median=%.1fms p95=%.1fms max=%.1fms over100ms=%d'%(receiver,k,len(gaps),(a[-1]-a[ix])/1000,statistics.median(gaps),gaps[int(len(gaps)*.95)],max(gaps),sum(g>100 for g in gaps)))
    if receiver=='Chrome' and kind=='A':print('Browser scheduled audio gaps >2ms:',sum(t-e>2 for t,e in zip(a[ix+1:],d[sender+'-gap'][ix:])))
