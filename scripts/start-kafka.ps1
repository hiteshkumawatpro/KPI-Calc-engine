$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
$kafkaHome = Join-Path $root 'runtime/kafka_2.13-4.3.1'
$configPath = Join-Path $root 'config/kafka-local.properties'
$java = (Get-Command java -ErrorAction Stop).Source
$classpath = Join-Path $kafkaHome 'libs/*'
$serverLogging = Join-Path $kafkaHome 'config/log4j2.yaml'
$serverLogs = Join-Path $root 'runtime/kafka-logs'
if (-not (Test-Path -LiteralPath (Join-Path $kafkaHome 'libs') -PathType Container)) {
    throw 'Extract the Apache Kafka 4.3.1 binary distribution under runtime first.'
}
Push-Location -LiteralPath $root
try {
    if (-not (Test-Path -LiteralPath 'runtime/kafka-data/meta.properties')) {
        $cluster = (& $java -cp $classpath kafka.tools.StorageTool random-uuid | Select-Object -Last 1)
        if ($LASTEXITCODE -ne 0 -or $cluster -notmatch '^[A-Za-z0-9_-]{22}$') {
            throw 'Kafka could not generate a cluster identifier.'
        }
        & $java -cp $classpath kafka.tools.StorageTool format --standalone -t $cluster -c $configPath
        if ($LASTEXITCODE -ne 0) { throw 'Kafka storage formatting failed.' }
    }
    & $java -Xms512m -Xmx1g "-Dlog4j2.configurationFile=$serverLogging" `
        "-Dkafka.logs.dir=$serverLogs" -cp $classpath kafka.Kafka $configPath
    if ($LASTEXITCODE -ne 0) { throw 'Kafka stopped with an error.' }
} finally {
    Pop-Location
}
