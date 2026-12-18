"""Pass the instrumented Linux desktop binary. Writes four logs in the current directory."""
import os, socket, struct, time, subprocess, collections, sys
from pathlib import Path
here=Path.cwd()
exe=Path(sys.argv[1]).absolute()
def run(what):
 s=socket.socket()
 s.bind(('127.0.0.1',0))
 s.listen(1);s.settimeout(4)
 with open(here/(what+'.log'),'wb') as out:
  proc=subprocess.Popen([exe,'127.0.0.1:%s'%s.getsockname()[1],'demo','D','--test'],env=dict(os.environ,CONFERENCE_HEADLESS='1'),stdout=out,stderr=subprocess.STDOUT)
  try:
   c,addr=s.accept()
   c.settimeout(5);c.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
   f=c.makefile('rb')
   assert f.read(4)==b'KCF1'
   for i in range(2): f.read(f.read(1)[0])
   c.sendall(b'\1')
   key=b'00000000-0000-4000-8000-000000000022|Loop'
   start=time.monotonic()
   while time.monotonic()-start<16:
    kind,pts,n=struct.unpack('!BQH',f.read(11))
    body=f.read(n)
    if kind and what=='video':continue
    if not kind and what=='audio':continue
    if what=='delay' and kind and time.monotonic()-start<2.8:continue
    c.sendall(struct.pack('!BQHH',kind,pts+135000000,len(key),n)+key+body)
  finally:
   proc.terminate();c.close();s.close()
   try:proc.wait(1)
   except:proc.kill()
 lines=(here/(what+'.log')).read_text().splitlines()
 print(what,collections.Counter(x.split(' ')[1] for x in lines if x.startswith('SAMPLE')), [x for x in lines if x.startswith('[Loop]')][-1:], flush=True)
import concurrent.futures
with concurrent.futures.ThreadPoolExecutor(4) as p:list(p.map(run,['both','video','audio','delay']))
