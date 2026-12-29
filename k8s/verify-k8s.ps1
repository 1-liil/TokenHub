<#
.SYNOPSIS
  End-to-end live verification of TokenHub on Kubernetes:
    1. Pod topology & multi-node podAntiAffinity spread
    2. MySQL schema count (24 tables) & mysql_native_password verification
    3. Frontend UI + Actuator liveness/readiness/info probes
    4. Full distributed business flow through K8s Service (2 replicas):
         admin login -> create & publish seckill activity -> seckill order (Redis/Lua + Stream)
         -> mock payment -> Transactional Outbox -> RabbitMQ -> async Quota Grant
    5. Pod self-healing & availability test (delete 1 backend Pod, verify continuous HTTP 200 & auto-recovery)
#>
param(
    [string]$BaseUrl = "http://localhost:30088",
    [switch]$SkipSelfHeal
)

$ErrorActionPreference = "Stop"
$Namespace = "tokenhub"

function Assert-True([bool]$Cond, [string]$Message) {
    if (-not $Cond) { throw "ASSERTION FAILED: $Message" }
    Write-Host "  [PASS] $Message" -ForegroundColor Green
}

Write-Host "=== 1. Cluster & Pod Topology ===" -ForegroundColor Cyan
$backendPodsJson = kubectl get pods -n $Namespace -l app=tokenhub-backend -o json | ConvertFrom-Json
$runningBackend = @($backendPodsJson.items | Where-Object { $_.status.phase -eq "Running" })
Assert-True ($runningBackend.Count -ge 2) "At least 2 tokenhub-backend Pods Running (actual: $($runningBackend.Count))"
$backendNodes = @($runningBackend | ForEach-Object { $_.spec.nodeName } | Select-Object -Unique)
Write-Host "  Backend Pods : $(($runningBackend | ForEach-Object { "$($_.metadata.name)@$($_.spec.nodeName)" }) -join ', ')"
if ($backendNodes.Count -ge 2) {
    Write-Host "  [PASS] podAntiAffinity spread backend replicas across $($backendNodes.Count) distinct nodes" -ForegroundColor Green
}

Write-Host "`n=== 2. MySQL Schema & Auth Verification ===" -ForegroundColor Cyan
$tableCount = ("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='tokenhub';" | kubectl exec -i -n $Namespace statefulset/mysql -- sh -c 'MYSQL_PWD=$MYSQL_PASSWORD mysql -utokenhub_app -N -B tokenhub').Trim()
Assert-True ($tableCount -eq "24") "MySQL app account sees exactly 24 tables in 'tokenhub' (actual: $tableCount)"

Write-Host "`n=== 3. Frontend UI & Kubernetes Health Probes ===" -ForegroundColor Cyan
$uiResp = Invoke-WebRequest -Uri "$BaseUrl/" -UseBasicParsing -TimeoutSec 10
Assert-True ($uiResp.StatusCode -eq 200) "Frontend UI GET $BaseUrl/ -> HTTP 200"

$healthz = (Invoke-WebRequest -Uri "$BaseUrl/healthz" -UseBasicParsing -TimeoutSec 5).Content.Trim()
Assert-True ($healthz -eq "ok") "Nginx self-health GET $BaseUrl/healthz -> ok"

$live = Invoke-RestMethod -Uri "$BaseUrl/api/actuator/health/liveness" -TimeoutSec 5
Assert-True ($live.status -eq "UP") "Backend livenessProbe /api/actuator/health/liveness -> UP"

$ready = Invoke-RestMethod -Uri "$BaseUrl/api/actuator/health/readiness" -TimeoutSec 5
Assert-True ($ready.status -eq "UP") "Backend readinessProbe /api/actuator/health/readiness -> UP"

$info = Invoke-RestMethod -Uri "$BaseUrl/api/actuator/info" -TimeoutSec 5
Assert-True ($null -ne $info.build.sha -and $info.build.source -eq "filtered") "Backend /api/actuator/info carries filtered T3 build stamp (sha=$($info.build.sha), builtAt=$($info.build.builtAt))"

$models = Invoke-RestMethod -Uri "$BaseUrl/api/models" -TimeoutSec 5
Assert-True ($models.success -eq $true -and $models.data.total -ge 2) "Catalog GET /api/models returns seeded demo models (total=$($models.data.total))"

Write-Host "`n=== 4. Full Business Loop (Seckill -> Stream -> Pay -> Outbox -> RabbitMQ -> Quota Grant) ===" -ForegroundColor Cyan
$adminPhone = "19900000999"
$cdTtl = [int](kubectl exec -n $Namespace statefulset/redis -- redis-cli TTL "login:code:cd:$adminPhone").Trim()
if ($cdTtl -gt 0) {
    Write-Host "  Waiting ${cdTtl}s for login code cooldown..." -ForegroundColor Yellow
    Start-Sleep -Seconds ($cdTtl + 1)
}
$codeResp = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/user/code?phone=$adminPhone" -TimeoutSec 5
Assert-True ($codeResp.success -eq $true) "POST /api/user/code for admin $adminPhone succeeded"
$code = (kubectl exec -n $Namespace statefulset/redis -- redis-cli GET "login:code:$adminPhone").Trim()
Assert-True ($code -match '^\d{6}$') "Fetched 6-digit login code from K8s Redis pod"

$loginBody = @{ phone = $adminPhone; code = $code } | ConvertTo-Json
$loginResp = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/user/login" -ContentType "application/json" -Body $loginBody -TimeoutSec 5
Assert-True ($loginResp.success -eq $true -and $loginResp.data) "Admin login succeeded and issued token"
$headers = @{ authorization = $loginResp.data }

# Create & publish a seckill activity
$nowEpoch = [DateTimeOffset]::UtcNow.ToUnixTimeSeconds()
$draftBody = @{
    packageId  = 1
    title      = "K8s-Verify-$(Get-Date -Format 'HHmmss')"
    priceCents = 1250
    stock      = 5
    beginEpoch = $nowEpoch - 60
    endEpoch   = $nowEpoch + 3600
} | ConvertTo-Json
$createResp = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/activities" -Headers $headers -ContentType "application/json" -Body $draftBody -TimeoutSec 5
Assert-True ($createResp.success -eq $true) "Admin created draft activity id=$($createResp.data)"
$activityId = $createResp.data

$pubResp = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/activities/$activityId/publish" -Headers $headers -TimeoutSec 5
Assert-True ($pubResp.success -eq $true) "Admin published activity $activityId (MySQL + Redis stock initialized)"

# Record balance before seckill
$beforeAcc = Invoke-RestMethod -Method Get -Uri "$BaseUrl/api/account/list" -Headers $headers -TimeoutSec 5
$beforeBal = 0L
foreach ($acc in $beforeAcc.data) {
    if ($acc.modelId -eq "1") { $beforeBal = [long]$acc.balance }
}

# Seckill order (Redis Lua + Redis Stream -> VoucherOrderStreamWorker -> MySQL)
$seckillResp = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/activities/$activityId/seckill" -Headers $headers -TimeoutSec 5
Assert-True ($seckillResp.success -eq $true) "Seckill accepted orderId=$($seckillResp.data)"
$orderId = [string]$seckillResp.data

# Wait for async Redis Stream worker to commit order as UNPAID
$orderStatus = $null
for ($i = 0; $i -lt 20; $i++) {
    $stResp = Invoke-RestMethod -Method Get -Uri "$BaseUrl/api/order/$orderId/status" -Headers $headers -TimeoutSec 5
    if ($stResp.success -and $stResp.data.status -eq "CREATED" -and $stResp.data.order.orderStatus -eq "UNPAID") {
        $orderStatus = $stResp.data.order.orderStatus
        break
    }
    Start-Sleep -Milliseconds 300
}
Assert-True ($orderStatus -eq "UNPAID") "Redis Stream consumer committed order $orderId -> UNPAID"

# Mock payment -> writes PAID + token_outbox in one transaction -> OutboxDispatcher -> RabbitMQ -> QuotaGrantListener
$payResp = Invoke-RestMethod -Method Post -Uri "$BaseUrl/api/order/$orderId/mock-pay" -Headers $headers -TimeoutSec 5
Assert-True ($payResp.success -eq $true) "Mock payment succeeded for order $orderId"

# Wait for Outbox + RabbitMQ async quota grant -> MOCK_SETTLED
$finalStatus = $null
for ($i = 0; $i -lt 30; $i++) {
    $stResp = Invoke-RestMethod -Method Get -Uri "$BaseUrl/api/order/$orderId/status" -Headers $headers -TimeoutSec 5
    if ($stResp.success -and $stResp.data.order -and ($stResp.data.order.orderStatus -in @("MOCK_SETTLED", "SETTLED", "GRANTED"))) {
        $finalStatus = $stResp.data.order.orderStatus
        break
    }
    Start-Sleep -Milliseconds 500
}
Assert-True ($finalStatus -in @("MOCK_SETTLED", "SETTLED", "GRANTED")) "Transactional Outbox + RabbitMQ async consumer granted order $orderId -> $finalStatus"

$afterAcc = Invoke-RestMethod -Method Get -Uri "$BaseUrl/api/account/list" -Headers $headers -TimeoutSec 5
$afterBal = 0L
foreach ($acc in $afterAcc.data) {
    if ($acc.modelId -eq "1") { $afterBal = [long]$acc.balance }
}
Assert-True (($afterBal - $beforeBal) -eq 100000L) "Token balance increased by 100,000 ($beforeBal -> $afterBal)"

# Inspect lease_owner in token_outbox (proves K8s Pod hostname owns the outbox lease!)
$outboxRow = ("SELECT state, lease_owner FROM token_outbox WHERE aggregate_id=$orderId LIMIT 1;" | kubectl exec -i -n $Namespace statefulset/mysql -- sh -c 'MYSQL_PWD=$MYSQL_PASSWORD mysql -utokenhub_app -N -B tokenhub').Trim()
Write-Host "  [INFO] Outbox row for order ${orderId}: $outboxRow" -ForegroundColor Gray

if (-not $SkipSelfHeal) {
    Write-Host "`n=== 5. Pod Self-Healing & Zero-Downtime Availability Test ===" -ForegroundColor Cyan
    $victim = $runningBackend[0].metadata.name
    Write-Host "  Deleting backend Pod: $victim (graceful termination)..."
    kubectl delete pod $victim -n $Namespace --wait=false | Out-Null

    # Probe service continuously during deletion to prove the other replica keeps serving 200
    $failedProbes = 0
    for ($i = 0; $i -lt 8; $i++) {
        try {
            $r = Invoke-RestMethod -Uri "$BaseUrl/api/models" -TimeoutSec 5
            if (-not $r.success) { $failedProbes++ }
        } catch {
            $failedProbes++
        }
        Start-Sleep -Milliseconds 700
    }
    Assert-True ($failedProbes -eq 0) "Continuous traffic during Pod termination had 0 failed requests (8/8 OK)"

    Write-Host "  Waiting for Deployment to self-heal back to 2/2 Ready..."
    kubectl rollout status deployment/tokenhub-backend -n $Namespace --timeout=180s | Out-Null
    $healedPods = @((kubectl get pods -n $Namespace -l app=tokenhub-backend -o json | ConvertFrom-Json).items |
        Where-Object { $_.status.phase -eq "Running" -and @($_.status.containerStatuses | Where-Object { $_.ready -eq $true }).Count -ge 1 })
    Assert-True ($healedPods.Count -ge 2) "Deployment self-healed back to $($healedPods.Count) Ready replicas"
}

Write-Host "`nALL KUBERNETES VERIFICATIONS PASSED!" -ForegroundColor Green
