/* Compile twice, once with -DPHONE. No Kafka or media devices required.
   Generate android.c in the include path using host.py first. */
#define main client_entry
#ifdef PHONE
#include "android.c"
#else
#include "../desktop/main.c"
#endif
#undef main
#include <assert.h>

typedef struct { GstClockTime pts[3]; gint count; gint released; } Samples;
static GstPadProbeReturn observe(GstPad *pad,GstPadProbeInfo *info,gpointer arg){
    (void)pad;
    Samples *s=arg;
    int n=g_atomic_int_get(&s->count);
    assert(n<3);
    s->pts[n]=GST_BUFFER_PTS(GST_PAD_PROBE_INFO_BUFFER(info));
    g_atomic_int_inc(&s->count);
    return GST_PAD_PROBE_OK;
}
static GstPadProbeReturn observe_release(GstPad *pad,GstPadProbeInfo *info,gpointer arg){
    (void)pad;(void)info;
    Samples *s=arg;
    g_atomic_int_inc(&s->released);
    return GST_PAD_PROBE_DROP;
}
static void check(GstElement *pipeline,GstElement *source,const char *output,Samples *s){
    gboolean sync=TRUE,auto_pts=TRUE,live=FALSE;
    GstFormat fmt=GST_FORMAT_UNDEFINED;
    GstElement *sink=gst_bin_get_by_name(GST_BIN(pipeline),output);
    assert(sink);
    g_object_get(sink,"sync",&sync,NULL);
    g_object_get(source,"is-live",&live,"do-timestamp",&auto_pts,"format",&fmt,NULL);
    assert(!sync&&live&&!auto_pts&&fmt==GST_FORMAT_TIME);
    gst_object_unref(sink);
    GstElement *j=gst_bin_get_by_name(GST_BIN(pipeline),
        (!strcmp(output,"display")||!strcmp(output,"videoOut"))?"vj":"aj");
    assert(j);
    guint latency=0,faststart=0;
    g_object_get(j,"latency",&latency,"faststart-min-packets",&faststart,NULL);
    assert(latency==10000&&faststart==3);
    GstPad *pad=gst_element_get_static_pad(j,"src");
    gst_pad_add_probe(pad,GST_PAD_PROBE_TYPE_BUFFER,observe_release,s,NULL);
    gst_object_unref(pad);
    gst_object_unref(j);
    pad=gst_element_get_static_pad(source,"src");
    gst_pad_add_probe(pad,GST_PAD_PROBE_TYPE_BUFFER,observe,s,NULL);
    gst_object_unref(pad);
}
int main(int argc,char **argv){
    gst_init(&argc,&argv);Samples samples[2]={0};
    const char *key="sender|PTS";
#ifdef PHONE
    Conference c={0};c.clock=gst_system_clock_obtain();
    Peer *p=g_new0(Peer,1);p->origin_us=-1;
    sync_surface(&c,key,p,NULL,NULL);assert(start_audio(&c,p,key,NULL,NULL));
    check(p->video,GST_ELEMENT(p->vsrc),"display",&samples[0]);
    check(p->audio,GST_ELEMENT(p->asrc),"sound",&samples[1]);
#else
    g_setenv("CONFERENCE_HEADLESS","1",TRUE);
    Peer *p=peer_new(key);assert(p);
    check(p->pipeline,p->video,"videoOut",&samples[0]);
    check(p->pipeline,p->audio,"audioOut",&samples[1]);
#endif
    for(int n=0;n<3;n++){
        if(n==2){
            for(int i=0;i<1000&&(g_atomic_int_get(&samples[0].count)<2||g_atomic_int_get(&samples[1].count)<2);i++)g_usleep(1000);
            g_usleep(100000);
            for(int k=0;k<2;k++){
                assert(g_atomic_int_get(&samples[k].count)==2);
                assert(g_atomic_int_get(&samples[k].released)==0);
            }
        }
        for(int k=0;k<2;k++){
            guint16 rtp_time=n*(k?320:6000);
            guint8 data[16]={128,96+k,0,10+n,0,0,(guint8)(rtp_time>>8),(guint8)rtp_time,0,0,0,5};
            guint64 pts=498000000ULL+n*(k?20000:66667);
#ifdef PHONE
            inject(&c,p,k,pts,data,sizeof(data));
#else
            inject(p,k,pts,data,sizeof(data));
#endif
        }
    }
    for(int k=0;k<2;k++){
        Samples *s=&samples[k];
        for(int i=0;i<1000&&g_atomic_int_get(&s->released)!=3;i++)g_usleep(1000);
        assert(g_atomic_int_get(&s->count)==3);
        assert(g_atomic_int_get(&s->released)==3);
        assert(GST_CLOCK_TIME_IS_VALID(s->pts[0]));
        assert(s->pts[1]-s->pts[0]==(k?20000:66667)*GST_USECOND);
        g_print("PASS %s released after three consecutive packets, sink sync=false, jitter=10000ms, appsrc delta=%" G_GUINT64_FORMAT " ns\n",k?"audio":"video",s->pts[1]-s->pts[0]);
    }
    peer_destroy(p);
#ifdef PHONE
    gst_object_unref(c.clock);
#endif
    return 0;
}
