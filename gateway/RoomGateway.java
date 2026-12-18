import com.sun.net.httpserver.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.*;
import java.io.*;
import java.net.*;
import java.nio.*;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

public class RoomGateway {
    static final int MAX_PACKET=1200, MAX_BATCH=256*(11+MAX_PACKET), MAX_SESSIONS=8;
    static final byte[] MAGIC={'K','C','F','1'};
    static final Map<String,Room> rooms=new ConcurrentHashMap<>();
    static final Map<String,Session> sessions=new ConcurrentHashMap<>();
    static final ExecutorService exec=Executors.newCachedThreadPool();
    static KafkaProducer<byte[],byte[]> producer;
    static Admin admin;
    static String bootstrap;
    record Packet(int kind,long pts,byte[] rtp){}
    record Incoming(byte[] key,Packet packet){}
    static class Session {
        final String id=UUID.randomUUID().toString();
        final Room room; final String name; final byte[] key;
        final ArrayBlockingQueue<Incoming> queue=new ArrayBlockingQueue<>(512);
        volatile boolean closed=false; volatile long last=System.nanoTime(); final boolean http;
        Session(Room r,String n,boolean http){
            room=r;name=n;this.http=http;key=(id+"|"+name).getBytes(StandardCharsets.UTF_8);
        }
        void offer(Incoming p){if(!queue.offer(p)){queue.poll();queue.offer(p);}}
        void close(){closed=true;room.members.remove(id);sessions.remove(id);}
    }
    static class Room {
        final String name,video,audio; final Map<String,Session> members=new ConcurrentHashMap<>();
        final CompletableFuture<Void> ready=new CompletableFuture<>();
        Room(String name){this.name=name;video="vc."+name+".video";audio="vc."+name+".audio";}
        void start(){
            exec.execute(()->{
                Properties p=new Properties();p.put("bootstrap.servers",bootstrap);
                p.put("group.id","conference-relay-"+UUID.randomUUID());p.put("enable.auto.commit","false");
                p.put("key.deserializer",ByteArrayDeserializer.class.getName());p.put("value.deserializer",ByteArrayDeserializer.class.getName());
                p.put("fetch.min.bytes","1");p.put("fetch.max.wait.ms","20");p.put("auto.offset.reset","latest");
                try(var c=new KafkaConsumer<byte[],byte[]>(p)){
                    var parts=List.of(new TopicPartition(video,0),new TopicPartition(audio,0));
                    c.assign(parts);c.seekToEnd(parts);for(var tp:parts)c.position(tp,Duration.ofSeconds(8));
                    ready.complete(null);
                    while(!Thread.currentThread().isInterrupted()){
                        for(var rec:c.poll(Duration.ofMillis(30))){
                            var h=rec.headers().lastHeader("pts-us");byte[] k=rec.key(),v=rec.value();
                            if(h==null||h.value().length!=8||k==null||k.length>150||k.length<38||v==null)continue;
                            int kind=rec.topic().equals(video)?0:1;long pts=ByteBuffer.wrap(h.value()).getLong();
                            if(!valid(kind,pts,v))continue;
                            var incoming=new Incoming(k,new Packet(kind,pts,v));
                            for(Session s:members.values())if(!s.closed&&!Arrays.equals(s.key,k))s.offer(incoming);
                        }
                    }
                }catch(Exception e){ready.completeExceptionally(e);System.err.println("Room "+name+" consumer: "+e);for(Session s:members.values())s.close();rooms.remove(name,this);}
            });
        }
    }
    static boolean valid(int kind,long pts,byte[] rtp){
        return (kind==0||kind==1)&&pts>=0&&pts<TimeUnit.DAYS.toMicros(365)&&rtp.length>=12&&rtp.length<=MAX_PACKET&&(rtp[0]&0xc0)==0x80&&(rtp[1]&127)==(kind==0?96:97);
    }
    static Packet readPacket(DataInputStream d)throws IOException{
        int kind=d.readUnsignedByte();long pts=d.readLong();int n=d.readUnsignedShort();
        if(n<12||n>MAX_PACKET)throw new IOException("Invalid RTP length");
        byte[] rtp=d.readNBytes(n);if(rtp.length!=n||!valid(kind,pts,rtp))throw new IOException("Invalid RTP packet");
        return new Packet(kind,pts,rtp);
    }
    static void sendPacket(DataOutputStream d,Incoming r)throws IOException{
        Packet p=r.packet();d.writeByte(p.kind);d.writeLong(p.pts);d.writeShort(r.key.length);d.writeShort(p.rtp.length);d.write(r.key);d.write(p.rtp);
    }
    static void publish(Session s,Packet p){
        if(s.closed)return;s.last=System.nanoTime();
        var r=new ProducerRecord<byte[],byte[]>(p.kind==0?s.room.video:s.room.audio,0,s.key,p.rtp);
        r.headers().add("pts-us",ByteBuffer.allocate(8).putLong(p.pts).array());
        producer.send(r,(m,e)->{if(e!=null)System.err.println("Kafka publish failed: "+e);});
    }
    static synchronized Session join(String room,String name,boolean http)throws Exception{
        if(!room.matches("[A-Za-z0-9_-]{1,32}")||!name.matches("[A-Za-z0-9 _.-]{1,32}"))throw new IllegalArgumentException("Use 1–32 ASCII room/name characters");
        Room r=rooms.get(room);
        if(r==null){
            if(rooms.size()>=16)throw new IllegalStateException("Lab room limit reached");
            r=new Room(room);
            for(String topic:List.of(r.video,r.audio)){
                try{admin.createTopics(List.of(new NewTopic(topic,1,(short)1).configs(Map.of("retention.ms","60000")))).all().get(8,TimeUnit.SECONDS);}
                catch(ExecutionException e){if(!(e.getCause() instanceof TopicExistsException))throw e;}
            }
            rooms.put(room,r);r.start();
        }
        r.ready.get(10,TimeUnit.SECONDS);
        if(r.members.size()>=MAX_SESSIONS)throw new IllegalStateException("Room full (8)");
        Session s=new Session(r,name,http);r.members.put(s.id,s);sessions.put(s.id,s);
        System.out.println("Joined "+room+" / "+name+" ("+s.id+")");return s;
    }
    static String smallString(DataInputStream d)throws IOException{
        int n=d.readUnsignedByte();if(n<1||n>32)throw new IOException("Invalid name length");byte[] b=d.readNBytes(n);if(b.length!=n)throw new EOFException();return new String(b,StandardCharsets.US_ASCII);
    }
    static void tcp(Socket socket){
        Session s=null;Future<?> writer=null;
        try(socket){
            socket.setTcpNoDelay(true);socket.setSoTimeout(20000);
            var in=new DataInputStream(new BufferedInputStream(socket.getInputStream()));
            var out=new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
            if(!Arrays.equals(in.readNBytes(4),MAGIC))throw new IOException("Bad protocol magic");
            String room=smallString(in),name=smallString(in);
            try{s=join(room,name,false);}catch(Exception e){out.writeByte(0);out.flush();throw e;}
            out.writeByte(1);out.flush();socket.setSoTimeout(0);
            final Session session=s;
            writer=exec.submit(()->{try{
                while(!session.closed){Incoming p=session.queue.poll(1,TimeUnit.SECONDS);if(p!=null){sendPacket(out,p);out.flush();}}
            }catch(Exception e){session.close();try{socket.close();}catch(IOException ignored){}}});
            while(!s.closed)publish(s,readPacket(in));
        }catch(EOFException|SocketException ignored){}
        catch(Exception e){System.err.println("TCP session: "+e);}
        finally{if(s!=null)s.close();if(writer!=null)writer.cancel(true);}
    }
    static void reply(HttpExchange e,int status,byte[] body,String type)throws IOException{
        e.getResponseHeaders().set("Content-Type",type);e.getResponseHeaders().set("Cache-Control","no-store");
        e.sendResponseHeaders(status,body.length==0?-1:body.length);if(body.length>0)e.getResponseBody().write(body);
    }
    static void text(HttpExchange e,int status,String t)throws IOException{reply(e,status,t.getBytes(StandardCharsets.UTF_8),"text/plain; charset=utf-8");}
    static Map<String,String> query(HttpExchange e){
        Map<String,String> m=new HashMap<>();String q=e.getRequestURI().getRawQuery();if(q==null)return m;
        for(String s:q.split("&")){int i=s.indexOf('=');if(i>0)m.put(URLDecoder.decode(s.substring(0,i),StandardCharsets.UTF_8),URLDecoder.decode(s.substring(i+1),StandardCharsets.UTF_8));}return m;
    }
    static void http(HttpExchange e,Path root,int port){
        try{
            String path=e.getRequestURI().getPath(),host=e.getRequestHeaders().getFirst("Host"),origin=e.getRequestHeaders().getFirst("Origin");
            // HTTP mode is only for local Chrome. IWA uses raw TCP and Android uses TCP.
            if(!("127.0.0.1:"+port).equals(host)&&!("localhost:"+port).equals(host)){text(e,403,"Loopback HTTP only");return;}
            if(path.startsWith("/api/")){
                if(origin!=null&&!origin.equals("http://"+host)){text(e,403,"Same origin required");return;}
                Map<String,String> q=query(e);
                if(path.equals("/api/join")&&e.getRequestMethod().equals("POST")){
                    var s=join(q.getOrDefault("room",""),q.getOrDefault("name",""),true);text(e,200,s.id);return;
                }
                Session s=sessions.get(q.getOrDefault("id",""));if(s==null||!s.http||s.closed){text(e,404,"Session expired");return;}s.last=System.nanoTime();
                if(path.equals("/api/send")&&e.getRequestMethod().equals("POST")){
                    byte[] data=e.getRequestBody().readNBytes(MAX_BATCH+1);if(data.length>MAX_BATCH){text(e,413,"Batch too large");return;}
                    var in=new DataInputStream(new ByteArrayInputStream(data));var list=new ArrayList<Packet>();
                    while(in.available()>0){if(list.size()>=256)throw new IOException("Too many packets");list.add(readPacket(in));}
                    for(Packet p:list)publish(s,p);text(e,204,"");return;
                }
                if(path.equals("/api/poll")&&e.getRequestMethod().equals("GET")){
                    var b=new ByteArrayOutputStream();var out=new DataOutputStream(b);Incoming p=s.queue.poll(700,TimeUnit.MILLISECONDS);
                    int n=0;while(p!=null){sendPacket(out,p);if(++n>=128)break;p=s.queue.poll();}reply(e,200,b.toByteArray(),"application/octet-stream");return;
                }
                if(path.equals("/api/leave")&&e.getRequestMethod().equals("POST")){s.close();text(e,204,"");return;}
                text(e,405,"Unknown endpoint/method");return;
            }
            if(!e.getRequestMethod().equals("GET")){text(e,405,"GET required");return;}
            String file=path.equals("/")?"index.html":path.substring(1);
            if(!Set.of("index.html","style.css","app.js","rtp.js","audio-worklet.js","manifest.webmanifest","icon.png").contains(file)){text(e,404,"Not found");return;}
            String type=file.endsWith(".js")?"text/javascript":file.endsWith(".css")?"text/css":file.endsWith(".png")?"image/png":file.endsWith(".webmanifest")?"application/manifest+json":"text/html; charset=utf-8";
            e.getResponseHeaders().set("Cross-Origin-Opener-Policy","same-origin");e.getResponseHeaders().set("Cross-Origin-Embedder-Policy","require-corp");
            reply(e,200,Files.readAllBytes(root.resolve(file)),type);
        }catch(Exception ex){try{text(e,503,ex.getMessage()==null?"Gateway error":ex.getMessage());}catch(Exception ignored){}System.err.println(ex);}finally{e.close();}
    }
    public static void main(String[] args)throws Exception{
        bootstrap=args.length>0?args[0]:"127.0.0.1:9092";
        String bind=args.length>1?args[1]:"0.0.0.0";
        int tcpPort=args.length>2?Integer.parseInt(args[2]):8091,httpPort=args.length>3?Integer.parseInt(args[3]):8090;
        Path root=Path.of(args.length>4?args[4]:"iwa").toAbsolutePath();
        Properties p=new Properties();p.put("bootstrap.servers",bootstrap);p.put("key.serializer",ByteArraySerializer.class.getName());p.put("value.serializer",ByteArraySerializer.class.getName());
        p.put("acks","1");p.put("enable.idempotence","false");p.put("linger.ms","0");p.put("compression.type","none");p.put("max.block.ms","1000");
        producer=new KafkaProducer<>(p);admin=Admin.create(Map.of("bootstrap.servers",bootstrap));
        var http=HttpServer.create(new InetSocketAddress("127.0.0.1",httpPort),32);http.createContext("/",e->http(e,root,httpPort));http.setExecutor(exec);http.start();
        var timer=Executors.newSingleThreadScheduledExecutor();timer.scheduleAtFixedRate(()->{for(Session s:sessions.values())if(s.http&&System.nanoTime()-s.last>TimeUnit.SECONDS.toNanos(25))s.close();},5,5,TimeUnit.SECONDS);
        try(var server=new ServerSocket()){server.bind(new InetSocketAddress(bind,tcpPort),32);
            System.out.printf("Kafka room gateway: TCP %s:%d · Chrome http://127.0.0.1:%d · Kafka %s%n",bind,tcpPort,httpPort,bootstrap);
            while(true){Socket s=server.accept();exec.submit(()->tcp(s));}
        }finally{http.stop(0);timer.shutdownNow();exec.shutdownNow();producer.close(Duration.ofSeconds(2));admin.close();}
    }
}
