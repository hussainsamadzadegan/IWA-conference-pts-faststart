# Windows and Android with RTP fast start

Both native clients use a 10-second RTP jitter buffer and
faststart-min-packets=3 for each remote participant's audio and video.
Each jitter buffer can begin releasing data after three consecutive RTP
packets. VP8 playback begins once a decodable keyframe arrives. Packet
loss during a call can still cause a pause with a 10-second jitter buffer.
Both sinks use sync=false. Appsrc uses explicit producer PTS in time format
with do-timestamp=false.

The supplied Windows x64 console executable requires your existing MSYS2
UCRT64 GStreamer runtime under C:\msys64. The launcher uses the bundled
desktop\conference.exe unless a local build exists in desktop\build-ucrt.
Use a fresh extraction. The APK is development signed for Android ARM64.

Extract to a fresh folder. Keep the existing PTS gateway running if it is
already started. The Chrome client and gateway are unchanged. Only the phone
and desktop need to join for these checks. The desktop receives remote video.
It has no local webcam preview.

Install the matching development-signed ARM64 APK on the Samsung. It updates the prior Kafka Conference 10s install-fix build. Join demo
using the same broker address as before. Use the front camera in a well-lit
room. Leave Send camera and Send mic on initially. Use headphones.

Run from this directory in PowerShell.

    powershell -ExecutionPolicy Bypass -File .\desktop\run.ps1 -VideoSink d3d11videosink

Look for "faststart=3 packets" and "audio/video sync=off". Keep the video
window open. After 15 seconds, compare several consecutive samples.

* Phone Y cam measures the central image after Camera2 conversion and
  rotation. Y enc measures the scaled image entering VP8. Both sample every
  eighth pixel across the center half of the frame. A value of -1 indicates
  no measurement. A paused camera leaves the last value on screen.
* If sent frames are increasing and both readings stay very low even in
  bright light, check capture, exposure and YUV conversion before networking.
  If only enc falls sharply, inspect scaling and the input layout.
* On Windows compare Video RTP, keyframes, decoded and rendered. Yavg and
  Ymax are sampled before the display. Counts at different stages need
  not match exactly. A growing rendered count means the sink accepted frames.
  It cannot verify the monitor. A value of -1 means no sink statistics.
* videoLeadMs is the mapped timestamp minus local running time at injection
  before the jitter buffer. It is not end-to-end delay. remaps counts large
  timeline corrections. The legacy -UnsyncedVideo switch is accepted
  for compatibility. Both sinks always use sync=false in this build.
* For blocks on the Samsung when viewing Desktop, compare the same scene
  with -VideoKbps 1200 added to the original run command. Desktop defaults
  to 520 kbps. A higher target uses more bandwidth. Check whether lost or
  late increases. A few initial noSurface packets are normal during startup.
  These phone RX totals cover active peers. Lost and late refer to current
  jitter buffers. TX counts queued RTP, not broker acknowledgements.
* The revised desktop lets either stream start while the other is silent.
  The original desktop held back video in a video-only test. This alone
  cannot establish the cause of an existing two-way call.

## Existing PTS project


Keep your PTS gateway and Kafka running. Stop any previous desktop client.
If using a KCF2 gateway, switch to the included KCF1 gateway.
The room demo uses vc.demo.video and vc.demo.audio. The KCF2 clients use
different topics and framing. No deletion or formatting is necessary.

## Windows

In PowerShell in this extracted project, with your existing JDK 27, Kafka 4.4
and UCRT64 GStreamer environment, start the gateway in one terminal.

    powershell -ExecutionPolicy Bypass -File .\start-gateway.ps1

To rebuild from source instead of using the included executable, run

    powershell -ExecutionPolicy Bypass -File .\desktop\build.ps1
    powershell -ExecutionPolicy Bypass -File .\desktop\run.ps1 -Room demo -Name Desktop -VideoSink d3d11videosink

Omit -VideoSink d3d11videosink for automatic selection. Keep the remote video
window open throughout the call. Closing it can stop the GStreamer sink.
Use headphones. If Chrome and the desktop compete for the same webcam, use
-Test on the desktop for synthetic color bars and tone or use separate devices.

## Samsung and browser

Install the separately delivered ARM64 APK. It uses the same package name and
development signing key as the previous no-PTS APK. Choose the Windows PC's
actual hotspot IPv4 address with port 9092, room demo and name Samsung.
Keep Kafka advertised.listeners reachable at that same IP and allow port 9092
only on your trusted LAN. Android connects directly through librdkafka.
Use a trusted private network because this demo has no authentication or
encryption and Kafka retains media on disk.

Open http://127.0.0.1:8090 on the PC and hard refresh. For the Chrome IWA use
the same dev proxy URL, reload or reinstall the proxy app, and use gateway
127.0.0.1:8091. Join demo as Chrome. The browser uses TCP in IWA mode and
localhost HTTP otherwise. This package contains dev proxy resources only.

## Timing

KCF1 frames carry kind, signed 64-bit big-endian microseconds, length and
RTP bytes. Incoming frames also include the key size and key. Each Kafka
record contains raw RTP, participant UUID|name key and an eight-byte pts-us
header. Desktop and Android use a shared A/V origin for each remote sender,
translate to local running time and set GST_BUFFER_PTS on appsrc buffers.
Native RTP jitter buffers use 10000 ms and sink clock sync is off. Browser WebCodecs and
Web Audio use a common sender timeline with 320 ms initial lead. This adds
latency for burst tolerance. It cannot correct dark camera exposures or GPU
problems. Timestamps are sender-relative, not synchronized wall clocks.

## Building the Android source

Use JDK 17+, Android SDK 36, NDK r27c, Gradle 8.13, CMake, Ninja,
GStreamer Android universal 1.26.10 and librdkafka 2.15.0 source.

    bash tools/build-rdkafka.sh /path/to/ndk /path/to/librdkafka-2.15.0 /path/to/rdkafka
    cd android
    gradle -PgstAndroidRoot=/path/to/gstreamer-android -PrdkafkaAndroidRoot=/path/to/rdkafka assembleDebug

The distributed APK reuses the existing Activity, assets and GStreamer runtime
with a rebuilt JNI library and static librdkafka. It is development signed.
"# IWA-conference-pts-faststart" 
