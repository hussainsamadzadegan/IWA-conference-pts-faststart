param(
 [string]$KafkaHome=(Join-Path $HOME 'Downloads\kafka_2.13-4.4.0'),
 [string]$Broker='127.0.0.1:9092',
 [string]$Bind='0.0.0.0',
 [int]$TcpPort=8091,
 [int]$HttpPort=8090,
 [switch]$OpenFirewall
)
$ErrorActionPreference='Stop'
$root=$PSScriptRoot
$jdk27='C:\Program Files\Java\jdk-27\bin\java.exe'
if(Test-Path $jdk27){$java=$jdk27}elseif($env:JAVA_HOME -and (Test-Path "$env:JAVA_HOME\bin\java.exe")){$java="$env:JAVA_HOME\bin\java.exe"}else{$java=(Get-Command java.exe).Source}
$libs=Join-Path $KafkaHome 'libs\*'
if(!(Test-Path (Join-Path $KafkaHome 'libs'))){throw "Kafka libs not found: $KafkaHome"}
if($OpenFirewall){
 $rule='KafkaConferenceGateway'+$TcpPort
 if(Get-NetFirewallRule -Name $rule -ErrorAction SilentlyContinue){Remove-NetFirewallRule -Name $rule}
 New-NetFirewallRule -Name $rule -DisplayName 'Kafka Conference Gateway LAN only' -Direction Inbound -Protocol TCP -LocalPort $TcpPort -Profile Any -RemoteAddress LocalSubnet -Action Allow | Out-Null
}
Write-Host "Native Android connects DIRECTLY to Kafka using the PC hotspot-assigned IPv4 and broker port 9092. Desktop and IWA connect to gateway TCP $TcpPort."
Get-NetIPConfiguration | Where-Object IPv4DefaultGateway | Select-Object InterfaceAlias,IPv4Address,IPv4DefaultGateway | Format-Table -AutoSize
Write-Host "Browser: http://127.0.0.1:${HttpPort}/"
Write-Host 'KCF1 / vc topics: use only the updated clients. Keep this terminal open. Ctrl+C stops the gateway. Do not expose this unauthenticated lab gateway to the internet.'
Push-Location $root
try {& $java -cp $libs 'gateway/RoomGateway.java' $Broker $Bind "$TcpPort" "$HttpPort" 'iwa';if($LASTEXITCODE -ne 0){throw "Gateway exited: $LASTEXITCODE"}} finally {Pop-Location}
