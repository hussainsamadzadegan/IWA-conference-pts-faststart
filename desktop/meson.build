project('kafka-conference-desktop','c',version:'1.1',default_options:['c_std=c99','warning_level=2'])
deps = [dependency('gstreamer-base-1.0'), dependency('gstreamer-1.0'), dependency('gstreamer-app-1.0'), dependency('gio-2.0'), dependency('gstreamer-video-1.0')]
executable('conference', 'main.c', dependencies:deps, install:false)
