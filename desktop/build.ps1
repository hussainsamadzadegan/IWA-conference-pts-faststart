param([string]$Msys='C:\msys64')
$ErrorActionPreference='Stop'
$prefix=Join-Path $Msys 'ucrt64'
$env:PATH="$prefix\bin;$Msys\usr\bin;$env:PATH"
$env:PKG_CONFIG_PATH="$prefix\lib\pkgconfig;$prefix\share\pkgconfig"
$env:PKG_CONFIG_LIBDIR=$env:PKG_CONFIG_PATH
$pc=Join-Path $prefix 'bin\pkg-config.exe'
if(!(Test-Path $pc)){$pc=Join-Path $prefix 'bin\pkgconf.exe'}
if(!(Test-Path $pc)){throw 'Install UCRT64 pkgconf.'}
$env:PKG_CONFIG=$pc
$env:CC=Join-Path $prefix 'bin\gcc.exe'
$meson=Join-Path $prefix 'bin\meson.exe'
Push-Location $PSScriptRoot
try{
 & $pc --modversion gstreamer-1.0 gstreamer-app-1.0 gstreamer-video-1.0 gio-2.0
 if($LASTEXITCODE -ne 0){throw 'Install MSYS2 UCRT64 GStreamer, GLib and pkgconf.'}
 if(!(Test-Path 'build-ucrt\build.ninja')){& $meson setup build-ucrt;if($LASTEXITCODE -ne 0){throw 'Meson setup failed'}}
 & $meson compile -C build-ucrt
 if($LASTEXITCODE -ne 0){throw 'Compile failed'}
}finally{Pop-Location}
