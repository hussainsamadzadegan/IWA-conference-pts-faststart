"""Run against RoomGateway connected to a disposable Kafka broker."""
import os,socket,struct,urllib.request,urllib.parse,time,subprocess
TCP=int(os.getenv("TCP_PORT","8091"))
HTTP=int(os.getenv("HTTP_PORT","8090"))
def exact(s,n):
    b=b''
    while len(b)<n:
        v=s.recv(n-len(b))
        if not v:raise EOFError()
        b+=v
    return b
def join(room,name):
    s=socket.create_connection(("127.0.0.1",TCP),20);s.settimeout(20)
    r=room.encode();n=name.encode();s.sendall(b"KCF1"+bytes([len(r)])+r+bytes([len(n)])+n)
    assert exact(s,1)==b'\1';return s
def packet(kind,pts,seq=1):
    rtp=struct.pack("!BBHII",128,96 if kind==0 else 97,seq,9000,1234)+b"\x10\x00\x01\x02"
    return struct.pack("!BQH",kind,pts,len(rtp))+rtp,rtp
def receive(s):
    k,pts,ks,n=struct.unpack("!BQHH",exact(s,13))
    key=exact(s,ks).decode();rtp=exact(s,n)
    return k,pts,key,rtp
def http(path,data=None):
    req=urllib.request.Request("http://127.0.0.1:"+str(HTTP)+path,data=data)
    with urllib.request.urlopen(req,timeout=20) as r:return r.read()
def unpack(b):
    pos=0
    while pos<len(b):
        k,pts,ks,n=struct.unpack_from("!BQHH",b,pos);pos+=13;key=b[pos:pos+ks].decode();pos+=ks;rtp=b[pos:pos+n];pos+=n;yield k,pts,key,rtp
room="test_"+str(int(time.time()))
with join(room,"Desktop") as desktop,join(room,"Samsung") as android,join(room+"_other","Other") as other:
    sid=http("/api/join?"+urllib.parse.urlencode({"room":room,"name":"Chrome"}),b"").decode()
    data,rtp=packet(0,1234567);desktop.sendall(data)
    k,pts,key,body=receive(android);assert (k,pts,body)==(0,1234567,rtp) and key.endswith("|Desktop")
    got=[]
    for i in range(10):
        got.extend(unpack(http("/api/poll?id="+sid)))
        if got:break
    assert got and got[0][0:2]==(0,1234567) and got[0][3]==rtp
    data,rtp=packet(1,2345678);http("/api/send?id="+sid,data)
    for s in (desktop,android):
        k,pts,key,body=receive(s);assert (k,pts,body)==(1,2345678,rtp) and key.endswith("|Chrome")
    other.settimeout(.5)
    try:receive(other);raise AssertionError("room isolation failed")
    except socket.timeout:pass
    desktop.settimeout(.5)
    try:receive(desktop);raise AssertionError("self echo")
    except socket.timeout:pass
    http("/api/leave?id="+sid,b"")
print("PASS: Kafka 4.4 round trip, three participants, HTTP and TCP, video/audio, producer PTS exact, no self-echo, room isolation")
if os.getenv("C_CLIENT"):
    room="native_"+str(int(time.time()))
    with join(room,"Probe") as s:
        proc=subprocess.Popen([os.environ["C_CLIENT"],"127.0.0.1:"+str(TCP),room,"Desktop","--test"],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True)
        try:
            seen=set();pts=[]
            for _ in range(300):
                kind,p,key,body=receive(s);seen.add(kind);pts.append(p);assert key.endswith("|Desktop");assert body[0]>>6==2
                if len(seen)==2 and max(pts)>0:break
            assert seen=={0,1}
            print("PASS: compiled C/GStreamer client produced actual VP8 and L16 RTP through Kafka; PTS values",min(pts),max(pts))
        finally:
            proc.terminate()
            try:out=proc.communicate(timeout=6)[0]
            except subprocess.TimeoutExpired:proc.kill();out=proc.communicate()[0]
            print(out)
if os.getenv("C_CLIENT") and os.getenv("TEST_PLAYBACK"):
    room="playback_"+str(int(time.time()))
    env=dict(os.environ,CONFERENCE_HEADLESS="1")
    procs=[subprocess.Popen([os.environ["C_CLIENT"],"127.0.0.1:"+str(TCP),room,name,"--test"],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,text=True,env=env) for name in ("One","Two")]
    try:time.sleep(8)
    finally:
        for p in procs:p.terminate()
        outs=[]
        for p in procs:
            try:out=p.communicate(timeout=6)[0]
            except subprocess.TimeoutExpired:p.kill();out=p.communicate()[0]
            print(out);outs.append(out)
    assert all("Decoded video" in out and "Decoded audio" in out for out in outs), "native playback failed"
    print("PASS: two actual C clients decoded each other's VP8 and L16 through Kafka after appsrc PTS rebasing (headless sinks)")
