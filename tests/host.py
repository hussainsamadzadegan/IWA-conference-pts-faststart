"""Generate Linux test adapters from production sources. Replace device I/O only."""
from pathlib import Path
import sys
out=Path(sys.argv[1])
probe=r'''
static void rendered(GstElement *sink,GstBuffer *buf,GstPad *pad,gpointer label){
 (void)sink;(void)pad;
 g_print("SAMPLE %s %lld %llu\n",(char*)label,(long long)g_get_monotonic_time(),(unsigned long long)GST_BUFFER_PTS(buf));
}
static void track(GstElement *pipe,const char *sink,const char *key,int audio){
 GstElement *e=gst_bin_get_by_name(GST_BIN(pipe),sink);
 gchar *label=g_strdup_printf("%s-%c",strchr(key,'|')+1,audio?'A':'V');
 g_signal_connect(e,"handoff",G_CALLBACK(rendered),label);gst_object_unref(e);
}
'''
s=Path('desktop/main.c').read_text().replace('static Peer *peer_new',probe+'static Peer *peer_new').replace('headless?"fakesink"','headless?"fakesink signal-handoffs=true"')
s=s.replace('    if(gst_element_set_state(p,GST_STATE_PLAYING)','    if(headless){track(p,"videoOut",key,0);track(p,"audioOut",key,1);}\n    if(gst_element_set_state(p,GST_STATE_PLAYING)')
(out/'desktop.c').write_text(s)
s=Path('android/app/src/main/jni/conference.c').read_text()
s='''typedef void JNIEnv;typedef void *jobject;typedef void ANativeWindow;
#define ANativeWindow_release(w) ((void)0)
#define __android_log_print(level,tag,...) g_printerr(__VA_ARGS__)
'''+s[s.index('#include <gst/gst.h>'):]
def cut(a,b,repl):
 global s
 i=s.index(a);j=s.index(b,i);s=s[:i]+repl+s[j:]
cut('static void call_text','static guint64 read_u64',probe+'''
static void call_text(JNIEnv *e,jobject a,const char*m,const char*t){g_print("%s %s\\n",m,t);}
static void report(JNIEnv *e,jobject a,const char*t){g_print("%s\\n",t);}
''')
cut('    if(p->video){gst_element_set_state','static void peer_destroy','''    if(p->video){gst_element_set_state(p->video,GST_STATE_NULL);gst_object_unref(p->vsrc);gst_object_unref(p->video);}
}
''')
cut('    g_mutex_lock(&c->mutex);ANativeWindow','    p->video=parse','    if(p->video)return;\n')
cut('    GstElement *sink=gst_bin_get_by_name','    if(gst_element_set_state(p->video','    track(p->video,"display",key,0);\n')
s=s.replace('glimagesink name=display','fakesink signal-handoffs=true name=display').replace('openslessink sync=false','fakesink signal-handoffs=true name=sound sync=false').replace('start_audio(Conference *c,Peer *p,','start_audio(Conference *c,Peer *p,const char* key,').replace('start_audio(c,p,env,a)','start_audio(c,p,key,env,a)').replace('    return p->asrc&&','    track(p->audio,"sound",key,1);return p->asrc&&')
s=s[:s.index('static gchar *jstr')]+'''
int main(int argc,char **argv){
 gst_init(&argc,&argv);Conference state={0},*c=&state;
 c->broker=argv[1];c->room=argv[2];c->key="00000000-0000-4000-8000-000000000022|Android";
 c->video_topic=g_strdup_printf("vc.%s.video",c->room);c->audio_topic=g_strdup_printf("vc.%s.audio",c->room);
 g_mutex_init(&c->mutex);c->windows=g_hash_table_new_full(g_str_hash,g_str_equal,g_free,window_destroy);c->peers=g_hash_table_new_full(g_str_hash,g_str_equal,g_free,peer_destroy);c->clock=gst_system_clock_obtain();
 Capture video={c,0},audio={c,1};
 if(!connect_kafka(c,NULL,NULL)||!start_capture(c,&video,&audio,NULL,NULL))return 1;
 GstCaps *caps=gst_caps_from_string("video/x-raw,format=I420,width=640,height=480,framerate=15/1");
 gst_app_src_set_caps(c->video_in,caps);gst_caps_unref(caps);
 gint64 start=g_get_monotonic_time(),next=0;int vi=0,ai=0;
 while(1){
 gint64 t=g_get_monotonic_time()-start;
 if(t>=vi*1000000LL/15){
 GstBuffer *b=gst_buffer_new_allocate(NULL,460800,NULL);gst_buffer_memset(b,0,45+vi%155,307200);gst_buffer_memset(b,307200,128,153600);
 GST_BUFFER_PTS(b)=vi++*GST_SECOND/15;GST_BUFFER_DURATION(b)=GST_SECOND/15;gst_app_src_push_buffer(c->video_in,b);}
 if(t>=ai*20000LL){GstBuffer *b=gst_buffer_new_allocate(NULL,640,NULL);gst_buffer_memset(b,0,ai%100,640);GST_BUFFER_PTS(b)=ai++*20*GST_MSECOND;GST_BUFFER_DURATION(b)=20*GST_MSECOND;gst_app_src_push_buffer(c->audio_in,b);}
 rd_kafka_message_t *m=rd_kafka_consumer_poll(c->consumer,3);if(m){receive(c,m,NULL,NULL);rd_kafka_message_destroy(m);}rd_kafka_poll(c->producer,0);
 if(t>=next){sweep(c,NULL,NULL);diagnostic_counts(c,NULL,NULL);bus_error(c->capture,NULL,NULL);next=t+1000000;}
 }}
'''
(out/'android.c').write_text(s)
