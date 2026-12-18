"""Bidirectional test proxy. Release accumulated TCP data every 120 ms."""
import socket,threading,select,time
def forward(a,b):
 try:
  while True:
   data=a.recv(65536)
   if not data:break
   deadline=time.monotonic()+.120
   while time.monotonic()<deadline and select.select([a],[],[],max(0,deadline-time.monotonic()))[0]:
    more=a.recv(65536)
    if not more:break
    data+=more
   b.sendall(data)
 except (OSError,ValueError):pass
 finally:a.close();b.close()
def start():
 s=socket.socket();s.bind(('127.0.0.1',0));s.listen()
 def accept():
  a,_=s.accept();b=socket.create_connection(('127.0.0.1',38091))
  for src,dst in [(a,b),(b,a)]:threading.Thread(target=forward,args=(src,dst),daemon=True).start()
 threading.Thread(target=accept,daemon=True).start()
 return str(s.getsockname()[1])
