param(
 [string]$Gateway='127.0.0.1:8091',
 [string]$Room='demo',
 [string]$Name='Desktop',
 [string]$Msys='C:\msys64',
 [switch]$Test,
 [ValidateSet('autovideosink','d3d11videosink','d3dvideosink','glimagesink')]
 [string]$VideoSink='autovideosink',
 [switch]$UnsyncedVideo, # accepted for older launch commands, now always active
 [switch]$Headless,
 [ValidateRange(200,4000)] [int]$VideoKbps=520,
 [switch]$DebugRtp
)
$ErrorActionPreference='Stop'
$env:PATH="$Msys\ucrt64\bin;$env:PATH"
$exe=Join-Path $PSScriptRoot 'build-ucrt\conference.exe'
if(!(Test-Path $exe)){$exe=Join-Path $PSScriptRoot 'conference.exe'}
if(!(Test-Path $exe)){throw 'Run build.ps1 first'}
$env:CONFERENCE_VIDEO_SINK=$VideoSink
$env:CONFERENCE_VIDEO_KBPS="$VideoKbps"
if($Headless){$env:CONFERENCE_HEADLESS='1'}else{Remove-Item Env:CONFERENCE_HEADLESS -ErrorAction SilentlyContinue}
if($DebugRtp){$env:GST_DEBUG='2,rtpjitterbuffer:4,rtpvp8depay:5,vp8dec:4'}
$arguments=@($Gateway,$Room,$Name)
if($Test){$arguments+='--test'}
& $exe @arguments
