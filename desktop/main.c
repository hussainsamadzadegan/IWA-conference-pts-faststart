#ifdef _WIN32
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <netinet/in.h>
#include <netinet/tcp.h>
#endif
#include <gst/gst.h>
#include <gst/base/gstbasesink.h>
#include <gst/app/gstappsink.h>
#include <gst/app/gstappsrc.h>
#include <gst/video/video.h>
#include <gio/gio.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>


typedef struct {
    guint8 kind;
    guint64 pts_us;
    guint16 len;
    guint8 data[1200];
} Packet;
typedef struct {
    GstElement *pipeline, *video, *audio;
    gint64 origin_us;
    GstClockTime local_origin;
    gint64 last_seen;
    GstElement *video_jitter, *audio_jitter;
    guint64 video_rtp, audio_rtp, markers, seq_missing, reordered;
    guint16 last_seq;
    guint32 ssrc;
    gboolean seq_valid;
    gint decoded_frames, keyframes, luma, luma_max;
    guint remaps;
    gint64 video_lead_ms;
} Peer;
typedef struct {
    GSocketConnection *connection;
    GInputStream *in; GOutputStream *out;
    GAsyncQueue *sendq;
    GHashTable *peers;
    GstElement *capture;
    gint stopped;
} Conference;
typedef struct {Conference *c; guint8 kind;} Capture;
static volatile sig_atomic_t interrupted;
static void handle_signal(int sig){(void)sig;interrupted=1;}
static guint16 u16(const guint8 *b){return (guint16)((b[0]<<8)|b[1]);}
static guint64 u64(const guint8 *b){guint64 n=0;int i;for(i=0;i<8;i++)n=(n<<8)|b[i];return n;}
static void put16(guint8 *b,guint16 n){b[0]=(guint8)(n>>8);b[1]=(guint8)n;}
static void put64(guint8 *b,guint64 n){int i;for(i=7;i>=0;i--){b[i]=(guint8)n;n>>=8;}}
static gboolean readn(GInputStream *s,void *b,gsize n){gsize got=0;return g_input_stream_read_all(s,b,n,&got,NULL,NULL)&&got==n;}
static gboolean writen(GOutputStream *s,const void *b,gsize n){gsize sent=0;return g_output_stream_write_all(s,b,n,&sent,NULL,NULL)&&sent==n;}
static GstClockTime running_time(GstElement *p){
    GstClock *clock=gst_element_get_clock(p);GstClockTime t=0,b=gst_element_get_base_time(p);
    if(clock){GstClockTime now=gst_clock_get_time(clock);if(now>=b)t=now-b;gst_object_unref(clock);}
    return t;
}
static void shutdown_connection(Conference *c){
    if(g_atomic_int_compare_and_exchange(&c->stopped,0,1)){
        GSocket *s=g_socket_connection_get_socket(c->connection);
        g_socket_shutdown(s,TRUE,TRUE,NULL);g_socket_close(s,NULL);
    }
}
static GstFlowReturn on_sample(GstAppSink *sink,gpointer data){
    Capture *cap=data;Conference *c=cap->c;GstSample *sample=gst_app_sink_pull_sample(sink);
    if(!sample)return GST_FLOW_EOS;
    if(!g_atomic_int_get(&c->stopped)){
        GstBuffer *b=gst_sample_get_buffer(sample);GstMapInfo map;
        if(b&&gst_buffer_map(b,&map,GST_MAP_READ)){
            if(map.size>=12&&map.size<=1200){
                Packet *p=g_new(Packet,1);p->kind=cap->kind;p->len=(guint16)map.size;
                GstClockTime pts=GST_BUFFER_PTS(b);
                if(!GST_CLOCK_TIME_IS_VALID(pts))pts=running_time(c->capture);
                p->pts_us=pts/GST_USECOND;memcpy(p->data,map.data,map.size);
                if(g_async_queue_length(c->sendq)>=512){Packet *old=g_async_queue_try_pop(c->sendq);g_free(old);}
                g_async_queue_push(c->sendq,p);
            }gst_buffer_unmap(b,&map);
        }
    }
    gst_sample_unref(sample);return GST_FLOW_OK;
}
static gpointer sender(gpointer data){
    Conference *c=data;
    while(!g_atomic_int_get(&c->stopped)){
        Packet *p=g_async_queue_timeout_pop(c->sendq,100000);
        if(p){guint8 header[11];header[0]=p->kind;put64(header+1,p->pts_us);put16(header+9,p->len);
            gboolean ok=writen(c->out,header,11)&&writen(c->out,p->data,p->len);g_free(p);
            if(!ok){shutdown_connection(c);break;}
        }
    }return NULL;
}
static void peer_destroy(gpointer data){
    Peer *p=data;
    gst_element_set_state(p->pipeline,GST_STATE_NULL);gst_object_unref(p->video);gst_object_unref(p->audio);gst_object_unref(p->video_jitter);gst_object_unref(p->audio_jitter);gst_object_unref(p->pipeline);g_free(p);
}
/* Probe complete compressed frames, not individual RTP fragments. */
static GstPadProbeReturn encoded_probe(GstPad *pad,GstPadProbeInfo *info,gpointer data){
    (void)pad;Peer *p=data;GstBuffer *b=GST_PAD_PROBE_INFO_BUFFER(info);
    if(b&&!GST_BUFFER_FLAG_IS_SET(b,GST_BUFFER_FLAG_DELTA_UNIT))g_atomic_int_inc(&p->keyframes);
    return GST_PAD_PROBE_OK;
}
/* Inspect decoded Y pixels before the Windows renderer, accounting for stride. */
static GstPadProbeReturn video_probe(GstPad *pad,GstPadProbeInfo *info,gpointer data){
    Peer *p=data;GstBuffer *b=GST_PAD_PROBE_INFO_BUFFER(info);
    if(!b)return GST_PAD_PROBE_OK;
    g_atomic_int_inc(&p->decoded_frames);
    GstCaps *caps=gst_pad_get_current_caps(pad);GstVideoInfo vi;GstVideoFrame f;
    if(caps&&gst_video_info_from_caps(&vi,caps)&&gst_video_frame_map(&f,&vi,b,GST_MAP_READ)){
        const guint8 *y=GST_VIDEO_FRAME_PLANE_DATA(&f,0);gint stride=GST_VIDEO_FRAME_PLANE_STRIDE(&f,0);
        guint width=GST_VIDEO_FRAME_WIDTH(&f),height=GST_VIDEO_FRAME_HEIGHT(&f);
        guint sum=0,n=0,max=0;
        /* Ignore the outer quarter, where portrait video may be letterboxed. */
        for(guint row=height/4;row<height*3/4;row+=8)
            for(guint col=width/4;col<width*3/4;col+=8){
                guint v=y[(gssize)row*stride+col];sum+=v;n++;if(v>max)max=v;
            }
        if(n){g_atomic_int_set(&p->luma,sum/n);g_atomic_int_set(&p->luma_max,max);}
        gst_video_frame_unmap(&f);
    }
    if(caps)gst_caps_unref(caps);
    return GST_PAD_PROBE_OK;
}
static void add_probe(GstElement *pipeline,const char *element,GstPadProbeCallback cb,Peer *peer){
    GstElement *e=gst_bin_get_by_name(GST_BIN(pipeline),element);
    if(e){GstPad *pad=gst_element_get_static_pad(e,"src");
        if(pad){gst_pad_add_probe(pad,GST_PAD_PROBE_TYPE_BUFFER,cb,peer,NULL);gst_object_unref(pad);}
        gst_object_unref(e);}
}
/* Auto sinks select their actual child at READY. Configure both existing
 * and dynamically added base sinks before they wait for a preroll buffer.
 * Disable clock waiting independently of preroll. appsrc keeps its PTS. */
static void configure_sink(GstBin *root,GstBin *parent,GstElement *e,gpointer data){
    (void)root;(void)parent;(void)data;
    if(GST_IS_BASE_SINK(e)){
        gst_base_sink_set_async_enabled(GST_BASE_SINK(e),FALSE);
        gst_base_sink_set_sync(GST_BASE_SINK(e),FALSE);
    }
}
static void independent_start(GstElement *pipeline){
    g_signal_connect(pipeline,"deep-element-added",G_CALLBACK(configure_sink),NULL);
    GstIterator *it=gst_bin_iterate_recurse(GST_BIN(pipeline));GValue v=G_VALUE_INIT;
    while(gst_iterator_next(it,&v)==GST_ITERATOR_OK){
        configure_sink(NULL,NULL,g_value_get_object(&v),NULL);g_value_reset(&v);
    }
    if(G_VALUE_TYPE(&v))g_value_unset(&v);
    gst_iterator_free(it);
}
static void video_sink_stats(Peer *p,gint64 *rendered,gint64 *dropped,gchar **actual){
    *rendered=*dropped=-1;*actual=g_strdup("unknown");
    GstElement *out=gst_bin_get_by_name(GST_BIN(p->pipeline),"videoOut");
    if(!out)return;
    GstElement *base=GST_IS_BASE_SINK(out)?gst_object_ref(out):NULL;
    if(!base&&GST_IS_BIN(out)){
        GstIterator *it=gst_bin_iterate_recurse(GST_BIN(out));GValue v=G_VALUE_INIT;
        while(!base&&gst_iterator_next(it,&v)==GST_ITERATOR_OK){
            GstElement *e=g_value_get_object(&v);
            if(GST_IS_BASE_SINK(e))base=gst_object_ref(e);
            g_value_reset(&v);
        }
        if(G_VALUE_TYPE(&v))g_value_unset(&v);
        gst_iterator_free(it);
    }
    if(base){
        GstElementFactory *f=gst_element_get_factory(base);
        if(f){g_free(*actual);*actual=g_strdup(gst_plugin_feature_get_name(GST_PLUGIN_FEATURE(f)));}
        GstStructure *st=gst_base_sink_get_stats(GST_BASE_SINK(base));guint64 val;
        if(st){
            if(gst_structure_get_uint64(st,"rendered",&val))*rendered=(gint64)val;
            if(gst_structure_get_uint64(st,"dropped",&val))*dropped=(gint64)val;
            gst_structure_free(st);
        }
        gst_object_unref(base);
    }
    gst_object_unref(out);
}
static Peer *peer_new(const char *key){
    GError *err=NULL;
    gboolean headless=g_getenv("CONFERENCE_HEADLESS")!=NULL;
    const char *selected=g_getenv("CONFERENCE_VIDEO_SINK");
    /* Only these trusted GStreamer factory names can be selected. */
    const char *vs="autovideosink";
    if(selected&&(!strcmp(selected,"d3d11videosink")||!strcmp(selected,"d3dvideosink")||!strcmp(selected,"glimagesink")))vs=selected;
    gchar *desc=g_strdup_printf(
        "appsrc name=v is-live=true format=time do-timestamp=false block=false max-buffers=512 max-bytes=0 leaky-type=downstream "
        "caps=application/x-rtp,media=video,encoding-name=VP8,clock-rate=90000,payload=96 "
        "! rtpjitterbuffer name=vj latency=10000 faststart-min-packets=3 drop-on-latency=false do-lost=true "
        "! rtpvp8depay name=depay wait-for-keyframe=true ! vp8dec "
        "! videoconvert ! video/x-raw,format=I420 ! identity name=pixels "
        "! queue max-size-buffers=24 max-size-bytes=0 max-size-time=0 leaky=downstream "
        "! videoconvert ! %s name=videoOut sync=false "
        "appsrc name=a is-live=true format=time do-timestamp=false block=false max-buffers=256 max-bytes=0 leaky-type=downstream "
        "caps=application/x-rtp,media=audio,encoding-name=L16,clock-rate=16000,channels=1,payload=97 "
        "! rtpjitterbuffer name=aj latency=10000 faststart-min-packets=3 drop-on-latency=false do-lost=true ! rtpL16depay ! audioconvert ! audioresample ! %s name=audioOut sync=false",
        headless?"fakesink":vs,headless?"fakesink":"autoaudiosink");
    GstElement *p=gst_parse_launch(desc,&err);g_free(desc);
    if(err||!p){g_printerr("Playback pipeline: %s\n",err?err->message:"NULL");g_clear_error(&err);if(p)gst_object_unref(p);return NULL;}
    Peer *peer=g_new0(Peer,1);peer->pipeline=p;peer->origin_us=-1;peer->last_seen=g_get_monotonic_time();
    peer->video=gst_bin_get_by_name(GST_BIN(p),"v");peer->audio=gst_bin_get_by_name(GST_BIN(p),"a");
    peer->video_jitter=gst_bin_get_by_name(GST_BIN(p),"vj");peer->audio_jitter=gst_bin_get_by_name(GST_BIN(p),"aj");
    g_atomic_int_set(&peer->luma,-1);g_atomic_int_set(&peer->luma_max,-1);
    add_probe(p,"depay",encoded_probe,peer);add_probe(p,"pixels",video_probe,peer);
    independent_start(p);
    if(gst_element_set_state(p,GST_STATE_PLAYING)==GST_STATE_CHANGE_FAILURE){peer_destroy(peer);return NULL;}
    g_print("Remote participant: %s | producer PTS enabled | jitter=10000ms | faststart=3 packets | sink=%s | audio/video sync=off\n",strchr(key,'|')?strchr(key,'|')+1:key,headless?"fakesink":vs);return peer;
}
static void packet_stats(Peer *p,guint8 kind,const guint8 *bytes){
    if(kind){p->audio_rtp++;return;}
    p->video_rtp++;if(bytes[1]&128)p->markers++;
    guint16 seq=u16(bytes+2);guint32 ssrc=((guint32)bytes[8]<<24)|((guint32)bytes[9]<<16)|((guint32)bytes[10]<<8)|bytes[11];
    if(p->seq_valid&&ssrc==p->ssrc){
        guint16 gap=(guint16)(seq-p->last_seq);
        if(gap==0||gap>=32768){p->reordered++;return;}
        if(gap>1)p->seq_missing+=gap-1;
    }
    p->seq_valid=TRUE;p->ssrc=ssrc;p->last_seq=seq;
}
static void report_peer(gpointer key,gpointer value,gpointer data){
    (void)data;Peer *p=value;const char *name=strchr((const char*)key,'|');name=name?name+1:key;
    GstStructure *stats=NULL;guint64 lost=0,late=0;
    g_object_get(p->video_jitter,"stats",&stats,NULL);
    if(stats){gst_structure_get_uint64(stats,"num-lost",&lost);gst_structure_get_uint64(stats,"num-late",&late);gst_structure_free(stats);}
    g_print("[%s] Video RTP=%" G_GUINT64_FORMAT " audio RTP=%" G_GUINT64_FORMAT
        " marker=%" G_GUINT64_FORMAT " seq gaps=%" G_GUINT64_FORMAT " reordered=%" G_GUINT64_FORMAT
        " jitter lost=%" G_GUINT64_FORMAT " late=%" G_GUINT64_FORMAT " keyframes=%d decoded=%d Yavg=%d Ymax=%d\n",
        name,p->video_rtp,p->audio_rtp,p->markers,p->seq_missing,p->reordered,lost,late,
        g_atomic_int_get(&p->keyframes),g_atomic_int_get(&p->decoded_frames),g_atomic_int_get(&p->luma),g_atomic_int_get(&p->luma_max));
    gint64 shown,dropped;gchar *actual;GstState current=GST_STATE_NULL,pending=GST_STATE_VOID_PENDING;
    gst_element_get_state(p->pipeline,&current,&pending,0);
    video_sink_stats(p,&shown,&dropped,&actual);
    g_print("[%s] %s sink=%s rendered=%" G_GINT64_FORMAT " dropped=%" G_GINT64_FORMAT
            " videoLeadMs=%" G_GINT64_FORMAT " remaps=%u\n",
            name,gst_element_state_get_name(current),actual,shown,dropped,p->video_lead_ms,p->remaps);
    g_free(actual);
    GstBus *bus=gst_element_get_bus(p->pipeline);GstMessage *m;
    while((m=gst_bus_pop_filtered(bus,GST_MESSAGE_ERROR|GST_MESSAGE_WARNING|GST_MESSAGE_LATENCY))){
        if(GST_MESSAGE_TYPE(m)==GST_MESSAGE_LATENCY)gst_bin_recalculate_latency(GST_BIN(p->pipeline));
        else{GError *e=NULL;gchar *d=NULL;
            if(GST_MESSAGE_TYPE(m)==GST_MESSAGE_ERROR)gst_message_parse_error(m,&e,&d);else gst_message_parse_warning(m,&e,&d);
            g_printerr("[%s] %s: %s (%s)\n",name,GST_OBJECT_NAME(GST_MESSAGE_SRC(m)),e?e->message:"Unknown",d?d:"");
            g_clear_error(&e);g_free(d);}
        gst_message_unref(m);
    }
    gst_object_unref(bus);
}
static void inject(Peer *p,guint8 kind,guint64 pts_us,const guint8 *bytes,guint16 len){
    GstClockTime now=running_time(p->pipeline);
    if(p->origin_us<0){p->origin_us=(gint64)pts_us;p->local_origin=now+150*GST_MSECOND;}
    gint64 delta=(gint64)pts_us-p->origin_us;
    gint64 mapped=(gint64)p->local_origin+delta*(gint64)GST_USECOND;
    // Sender PTS is relative to that sender's common capture timeline, not our clock.
    // Rebase on first packet; never inject absolute remote timestamps into appsrc.
    if(mapped<0)return;
    if(mapped+2*(gint64)GST_SECOND<(gint64)now||mapped>(gint64)now+3*(gint64)GST_SECOND){
        p->remaps++;p->origin_us=(gint64)pts_us;p->local_origin=now+150*GST_MSECOND;mapped=(gint64)p->local_origin;
    }
    if(!kind)p->video_lead_ms=(mapped-(gint64)now)/(gint64)GST_MSECOND;
    GstBuffer *b=gst_buffer_new_allocate(NULL,len,NULL);if(!b)return;
    gst_buffer_fill(b,0,bytes,len);
    GST_BUFFER_PTS(b)=(GstClockTime)mapped; // equivalent to setPresentationTimestamp()
    GST_BUFFER_DTS(b)=GST_CLOCK_TIME_NONE;
    GstFlowReturn flow=gst_app_src_push_buffer(GST_APP_SRC(kind? p->audio:p->video),b);
    if(flow!=GST_FLOW_OK&&flow!=GST_FLOW_FLUSHING)g_printerr("appsrc flow: %s\n",gst_flow_get_name(flow));
}
static gboolean stale(gpointer key,gpointer value,gpointer data){
    (void)key;Peer *p=value;gint64 now=*(gint64*)data;return now-p->last_seen>15*G_USEC_PER_SEC;
}
static gpointer receiver(gpointer data){
    Conference *c=data;guint8 header[13],bytes[1200];gchar key[151];
    guint64 count=0;gint64 next=g_get_monotonic_time()+G_USEC_PER_SEC;
    while(!g_atomic_int_get(&c->stopped)&&readn(c->in,header,13)){
        guint8 kind=header[0];guint64 pts=u64(header+1);guint16 k=u16(header+9),n=u16(header+11);
        if(kind>1||k<1||k>150||n<12||n>1200||pts>G_GINT64_CONSTANT(31536000000000))break;
        if(!readn(c->in,key,k)||!readn(c->in,bytes,n))break;
        key[k]=0;Peer *p=g_hash_table_lookup(c->peers,key);
        if(!p){if(g_hash_table_size(c->peers)>=8)continue;p=peer_new(key);if(!p)continue;g_hash_table_insert(c->peers,g_strdup(key),p);}
        p->last_seen=g_get_monotonic_time();packet_stats(p,kind,bytes);inject(p,kind,pts,bytes,n);count++;
        if(p->last_seen>=next){
            gint64 now=p->last_seen;g_hash_table_foreach(c->peers,report_peer,NULL);
            g_hash_table_foreach_remove(c->peers,stale,&now);
            g_print("RTP received: %" G_GUINT64_FORMAT " · sender PTS %" G_GUINT64_FORMAT " us\n",count,pts);next=now+G_USEC_PER_SEC;
        }
    }
    shutdown_connection(c);return NULL;
}
static gboolean valid_ascii(const char *s,gboolean room){
    gsize n=strlen(s);if(n<1||n>32)return FALSE;
    for(;*s;s++){if(!g_ascii_isalnum(*s)&&*s!='_'&&*s!='-'&&(room||(*s!=' '&&*s!='.')))return FALSE;}
    return TRUE;
}
int main(int argc,char **argv){
    gst_init(&argc,&argv);
    if(argc<4){g_printerr("Usage: conference HOST:PORT ROOM NAME [--test]\n");return 2;}
    if(!valid_ascii(argv[2],TRUE)||!valid_ascii(argv[3],FALSE)){g_printerr("Invalid room/name\n");return 2;}
    gboolean test=argc>4&&!strcmp(argv[4],"--test");
    Conference c={0};GError *error=NULL;GSocketClient *client=g_socket_client_new();g_socket_client_set_timeout(client,25);
    c.connection=g_socket_client_connect_to_host(client,argv[1],8091,NULL,&error);g_object_unref(client);
    if(!c.connection){g_printerr("Gateway: %s\n",error->message);g_clear_error(&error);return 1;}
    GSocket *socket=g_socket_connection_get_socket(c.connection);g_socket_set_option(socket,IPPROTO_TCP,TCP_NODELAY,1,NULL);
    c.in=g_io_stream_get_input_stream(G_IO_STREAM(c.connection));c.out=g_io_stream_get_output_stream(G_IO_STREAM(c.connection));
    guint8 n=(guint8)strlen(argv[2]),m=(guint8)strlen(argv[3]),ack=0;
    if(!writen(c.out,"KCF1",4)||!writen(c.out,&n,1)||!writen(c.out,argv[2],n)||!writen(c.out,&m,1)||!writen(c.out,argv[3],m)||!readn(c.in,&ack,1)||ack!=1){g_printerr("Join rejected; inspect gateway log.\n");g_object_unref(c.connection);return 1;}
    g_socket_set_timeout(socket,0);c.sendq=g_async_queue_new_full(g_free);c.peers=g_hash_table_new_full(g_str_hash,g_str_equal,g_free,peer_destroy);
    const char *opt=g_getenv("CONFERENCE_VIDEO_KBPS");
    gint kbps=opt?(gint)g_ascii_strtoll(opt,NULL,10):520;
    if(kbps<200||kbps>4000)kbps=520;
    g_print("PTS enabled | sink sync=off | VP8 target %d kbps | independent playback startup\n",kbps);
    gchar *desc=g_strdup_printf(
        "%s ! queue ! videoconvert ! videoscale ! videorate ! video/x-raw,width=640,height=480,framerate=15/1 "
        "! vp8enc deadline=1 target-bitrate=%d keyframe-max-dist=15 threads=2 ! rtpvp8pay pt=96 mtu=1200 picture-id-mode=0 "
        "! appsink name=vs emit-signals=true sync=false max-buffers=64 drop=false "
        "%s ! queue ! audioconvert ! audioresample ! audio/x-raw,format=S16BE,rate=16000,channels=1 "
        "! rtpL16pay pt=97 mtu=1200 max-ptime=20000000 ! appsink name=as emit-signals=true sync=false max-buffers=64 drop=false",
        test?"videotestsrc is-live=true pattern=smpte":"autovideosrc",kbps*1000,test?"audiotestsrc is-live=true wave=sine freq=400":"autoaudiosrc");
    c.capture=gst_parse_launch(desc,&error);g_free(desc);
    if(error||!c.capture){g_printerr("Capture: %s\n",error?error->message:"NULL");g_clear_error(&error);if(c.capture)gst_object_unref(c.capture);g_hash_table_unref(c.peers);g_async_queue_unref(c.sendq);g_object_unref(c.connection);return 1;}
    Capture video={&c,0},audio={&c,1};GstElement *v=gst_bin_get_by_name(GST_BIN(c.capture),"vs"),*a=gst_bin_get_by_name(GST_BIN(c.capture),"as");
    g_signal_connect(v,"new-sample",G_CALLBACK(on_sample),&video);g_signal_connect(a,"new-sample",G_CALLBACK(on_sample),&audio);
    gst_object_unref(v);gst_object_unref(a);
    GThread *tx=g_thread_new("send",sender,&c),*rx=g_thread_new("receive",receiver,&c);
    signal(SIGINT,handle_signal);signal(SIGTERM,handle_signal);
    if(gst_element_set_state(c.capture,GST_STATE_PLAYING)==GST_STATE_CHANGE_FAILURE)shutdown_connection(&c);
    GstBus *bus=gst_element_get_bus(c.capture);g_print("Joined %s as %s. Capture %s. Ctrl+C to leave. Use headphones.\n",argv[2],argv[3],test?"test":"webcam/mic");
    while(!interrupted&&!g_atomic_int_get(&c.stopped)){
        GstMessage *msg=gst_bus_timed_pop_filtered(bus,200*GST_MSECOND,GST_MESSAGE_ERROR|GST_MESSAGE_EOS);
        if(msg){if(GST_MESSAGE_TYPE(msg)==GST_MESSAGE_ERROR){GError *e=NULL;gchar *d=NULL;gst_message_parse_error(msg,&e,&d);g_printerr("Capture: %s\n",e->message);g_clear_error(&e);g_free(d);}gst_message_unref(msg);break;}
    }
    shutdown_connection(&c);gst_element_set_state(c.capture,GST_STATE_NULL);g_thread_join(tx);g_thread_join(rx);
    gst_object_unref(bus);gst_object_unref(c.capture);g_hash_table_unref(c.peers);g_async_queue_unref(c.sendq);g_object_unref(c.connection);return 0;
}
