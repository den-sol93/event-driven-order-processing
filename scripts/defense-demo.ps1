#Requires -Version 7.0

$ErrorActionPreference = 'Stop'
$project = "mvp110-demo-$([Guid]::NewGuid().ToString('N').Substring(0, 8))"
$topic = 'orders.events.v1'
$group = 'payment-service.v1'
$orderApi = 'http://127.0.0.1:8000'
$kafkaBin = '/opt/kafka/bin'

function Invoke-DemoCompose {
    & docker compose --file compose.yaml --env-file .env.example --project-name $project @args
    if ($LASTEXITCODE -ne 0) {
        throw "Docker Compose command failed: $($args -join ' ')"
    }
}

function New-DemoOrder {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    $response = Invoke-WebRequest "$orderApi/orders" -Method Post -ContentType 'application/json' `
        -Body '{"amount_minor":1250,"currency":"RUB"}' -TimeoutSec 5
    $postMs = [math]::Round($clock.Elapsed.TotalMilliseconds)
    $order = $response.Content | ConvertFrom-Json
    if ($response.StatusCode -ne 201 -or $order.status -ne 'pending_payment') {
        throw 'Expected HTTP 201 and pending_payment from POST /orders'
    }
    @{
        id = [Guid]$order.order_id
        correlationId = [Guid]$order.correlation_id
        postMs = $postMs
        clock = $clock
    }
}

function Wait-DemoTerminal([Guid]$OrderId) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    do {
        $response = Invoke-WebRequest "$orderApi/orders/$OrderId" -TimeoutSec 5
        if ($response.StatusCode -ne 200) { throw 'Expected HTTP 200 from GET /orders' }
        $current = $response.Content | ConvertFrom-Json
        if ($current.status -in @('paid', 'payment_failed')) { return $current }
        Start-Sleep -Milliseconds 250
    } while ($clock.Elapsed.TotalSeconds -lt 30)
    throw "Order $OrderId did not reach a terminal status"
}

function Get-DemoOutbox([Guid]$OrderId) {
    $query = @"
SELECT json_build_object(
    'order_id', o.id, 'correlation_id', o.correlation_id, 'status', o.status,
    'event_id', b.event_id, 'topic', b.topic, 'published_at', b.published_at
)
FROM orders o JOIN outbox b ON b.order_id = o.id WHERE o.id = '$OrderId';
"@
    $result = @(Invoke-DemoCompose exec -T orders-db psql -X -U orders -d orders -Atc $query)
    if ($result.Count -ne 1) { throw "Expected a single order and outbox row for $OrderId" }
    $result[0] | ConvertFrom-Json
}

function Get-DemoOffsets {
    $offsets = @{}
    $rows = Invoke-DemoCompose exec -T kafka "$kafkaBin/kafka-consumer-groups.sh" `
        --bootstrap-server kafka:29092 --group $group --describe --timeout 5000
    foreach ($row in $rows) {
        $fields = $row.Trim() -split '\s+'
        if ($fields.Count -ge 4 -and $fields[0] -eq $group -and $fields[1] -eq $topic `
                -and $fields[3] -match '^\d+$') {
            $offsets[[int]$fields[2]] = [long]$fields[3]
        }
    }
    return $offsets
}

function Wait-DemoDelivery($Order, $Terminal, [hashtable]$Previous) {
    $clock = [Diagnostics.Stopwatch]::StartNew()
    do {
        $outbox = Get-DemoOutbox $Order.id
        $current = Get-DemoOffsets
        $advanced = @($current.GetEnumerator() | Where-Object { $_.Value -gt $Previous[$_.Key] })
        if ($advanced.Count -gt 1) { throw 'More than one partition advanced on the demo topic' }
        if ($outbox.published_at -and $advanced.Count -eq 1) {
            $partition = $advanced[0].Key
            $recordOffset = $advanced[0].Value - 1
            $record = @(Invoke-DemoCompose exec -T kafka "$kafkaBin/kafka-console-consumer.sh" `
                --bootstrap-server kafka:29092 --topic $topic --partition $partition `
                --offset $recordOffset --max-messages 1 --timeout-ms 5000 `
                --formatter-property print.offset=true --formatter-property print.key=true)
            if ($record.Count -ne 1) { throw 'Expected one Kafka record' }
            $offsetField, $key, $payload = $record[0] -split "`t", 3
            $event = $payload | ConvertFrom-Json
            if ($offsetField -ne "Offset:$recordOffset" -or $key -ne "$($Order.id)" `
                    -or $event.event_type -ne 'order.created' -or $event.event_id -ne $outbox.event_id `
                    -or $event.order_id -ne $outbox.order_id `
                    -or $event.correlation_id -ne $outbox.correlation_id `
                    -or $Terminal.order_id -ne "$($Order.id)" `
                    -or $Terminal.correlation_id -ne "$($Order.correlationId)" `
                    -or $outbox.correlation_id -ne "$($Order.correlationId)" `
                    -or $Terminal.status -ne $outbox.status) {
                throw 'Kafka, PostgreSQL and HTTP refer to different data'
            }
            return @{
                outbox = $outbox
                offsets = $current
                kafka = [ordered]@{
                    group = $group
                    partition = $partition
                    record_offset = $recordOffset
                    committed_before = $Previous[$partition]
                    committed_after = $current[$partition]
                }
            }
        }
        Start-Sleep -Milliseconds 250
    } while ($clock.Elapsed.TotalSeconds -lt 30)
    throw "No publication and committed offset found for order $($Order.id)"
}

# Use the example settings even when a developer has a different local environment.
$original = @{}
$settings = ConvertFrom-StringData (Get-Content .env.example -Raw)
try {
    foreach ($name in $settings.Keys) {
        $original[$name] = [Environment]::GetEnvironmentVariable($name, 'Process')
        [Environment]::SetEnvironmentVariable($name, $settings[$name], 'Process')
    }

    Invoke-DemoCompose up --build -d --wait --wait-timeout 60 | Out-Null
    $orderContainer = Invoke-DemoCompose ps -q order-service
    $initialOffsets = Get-DemoOffsets
    $normal = New-DemoOrder
    $normalResult = Wait-DemoTerminal $normal.id
    $normalMs = [math]::Round($normal.clock.Elapsed.TotalMilliseconds)
    $normalProof = Wait-DemoDelivery $normal $normalResult $initialOffsets
    [ordered]@{
        stage = 'normal'; post_status = 201; initial_status = 'pending_payment'
        get_status = 200; post_ms = $normal.postMs; post_to_terminal_ms = $normalMs
        outbox = $normalProof.outbox; kafka = $normalProof.kafka
    } | ConvertTo-Json -Depth 5 -Compress

    Invoke-DemoCompose stop kafka | Out-Null
    if (-not (Invoke-DemoCompose ps --status exited -q kafka)) { throw 'Kafka is still running' }
    $ready = Invoke-WebRequest "$orderApi/ready" -TimeoutSec 5
    $outage = New-DemoOrder
    $pending = Get-DemoOutbox $outage.id
    if ($ready.StatusCode -ne 200 -or $pending.status -ne 'pending_payment' `
            -or $null -ne $pending.published_at -or $pending.correlation_id -ne "$($outage.correlationId)") {
        throw 'Expected readiness and a committed order with unpublished outbox'
    }
    [ordered]@{
        stage = 'broker_stopped'; readiness_status = $ready.StatusCode
        post_status = 201; post_ms = $outage.postMs; outbox = $pending
    } | ConvertTo-Json -Depth 5 -Compress

    $recovery = [Diagnostics.Stopwatch]::StartNew()
    Invoke-DemoCompose up -d --wait --wait-timeout 60 kafka | Out-Null
    $recovered = Wait-DemoTerminal $outage.id
    $recoveryMs = [math]::Round($recovery.Elapsed.TotalMilliseconds)
    if ($orderContainer -ne (Invoke-DemoCompose ps -q order-service)) {
        throw 'Order Service container changed during broker recovery'
    }
    $recoveredProof = Wait-DemoDelivery $outage $recovered $normalProof.offsets
    if ($recoveredProof.outbox.event_id -ne $pending.event_id) { throw 'The event_id changed' }
    [ordered]@{
        stage = 'recovered'; get_status = 200; restart_to_terminal_ms = $recoveryMs
        order_container_recreated = $false
        outbox = $recoveredProof.outbox; kafka = $recoveredProof.kafka
    } | ConvertTo-Json -Depth 5 -Compress
} finally {
    try {
        Invoke-DemoCompose down --volumes | Out-Null
    } finally {
        foreach ($name in $original.Keys) {
            [Environment]::SetEnvironmentVariable($name, $original[$name], 'Process')
        }
    }
}
