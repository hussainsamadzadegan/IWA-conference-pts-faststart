# Verification

pts_check.txt records the two local pipeline checks. Both read back the
jitter latency, fast start threshold, and sink sync. They verify the
producer PTS at appsrc and confirm that the jitter buffers release three
consecutive RTP packets before the ordinary 10-second startup deadline.
The jitter buffer probe drops RTP before decoding. Android uses a Linux
adapter for device I/O. APK signature and alignment checks are in apk.txt.
Physical playback and installation were outside these checks.

To repeat the focused tests on Linux, first run python tests/host.py BUILD_DIR.
Compile tests/pts_check.c with -I BUILD_DIR once with -DPHONE and once
without it. Link GStreamer app, base, video, GIO and librdkafka. Run both binaries.

## Optional integration tests

The call test uses a real Kafka 4.4 broker, RoomGateway, Chromium with fake
media over localhost HTTP, and two Linux GStreamer processes. host.py generates
instrumented versions of desktop/main.c and the Android JNI conference.c.
The desktop uses its test sources. Android uses synthetic I420 images and PCM
in place of Camera2/AudioRecord and retains its real native librdkafka producer,
consumer, payloader, PTS mapping and decode pipelines. Unsynchronized fakesink
handoffs measure local presentation intervals before physical device output.
The browser test instruments canvas drawing and Web Audio scheduled starts.
Browser audio is scheduled time, not measured sound at the speaker.

The burst proxy holds traffic to and from the desktop for 120 ms per batch.
Each receiver has two remote senders. V means video frames, A means audio
buffers. After ignoring the first two seconds per stream the script reports
interval counts and statistics. The test is short and host scheduling can
influence results. Chrome and native camera rates may differ. There is no
measurement of physical lip sync, speaker quality, or display brightness.

For a repeat run from the project root, generate adapters with python tests/host.py
BUILD_DIR and compile the two generated C files as BUILD_DIR/desktop and
BUILD_DIR/android with GStreamer app/video, GIO and librdkafka development
libraries. Use a disposable broker on 49092, Java gateway on loopback TCP
38091 and HTTP 38090. Put Chrome Headless Shell under BUILD_DIR/
chrome-headless-shell-linux64/chrome-headless-shell and install Python
Playwright. Run python tests/call.py BUILD_DIR. The test uses a fresh room.
Run node tests/rtp.test.cjs separately for wire-level checks.
