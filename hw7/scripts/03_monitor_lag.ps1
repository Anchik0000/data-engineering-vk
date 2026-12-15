param(
    [int]$IntervalSeconds = 10,
    [int]$Iterations = 60
)

$logFile = Join-Path $PSScriptRoot "..\logs\kafka_lag.log"
New-Item -ItemType Directory -Force -Path (Split-Path $logFile) | Out-Null

for ($i = 1; $i -le $Iterations; $i++) {
    $ts = (Get-Date).ToString("yyyy-MM-ddTHH:mm:ssK")
    "=== [$ts] Snapshot #$i ===" | Out-File -FilePath $logFile -Append -Encoding utf8
    docker exec hh-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group decision-service-group --describe 2>&1 |
        Out-File -FilePath $logFile -Append -Encoding utf8
    docker exec hh-kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group iceberg-sink-group --describe 2>&1 |
        Out-File -FilePath $logFile -Append -Encoding utf8
    "" | Out-File -FilePath $logFile -Append -Encoding utf8
    Start-Sleep -Seconds $IntervalSeconds
}
