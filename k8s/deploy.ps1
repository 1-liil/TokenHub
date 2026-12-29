<#
.SYNOPSIS
  Build TokenHub container images, create SQL init ConfigMap, and deploy to Kubernetes.
.DESCRIPTION
  Works on both Kind (local multi-node K8s) and Docker Desktop Kubernetes.
  If a Kind cluster context (`kind-*`) is active, images are automatically loaded into
  the cluster nodes so imagePullPolicy=IfNotPresent uses your local builds directly.
#>
param(
    [string]$Tag = "v0.8.1",
    [switch]$SkipBuild,
    [switch]$ApplyHpa,
    [switch]$ApplyIngress
)

$ErrorActionPreference = "Stop"

$RootDir    = Split-Path -Parent $PSScriptRoot
$BackendDir = Join-Path $RootDir "backend"
$WebDir     = Join-Path $RootDir "frontend"
$ManifestDir = Join-Path $PSScriptRoot "manifests"
$Namespace  = "tokenhub"

function Assert-Command([string]$Name) {
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Required command not found in PATH: $Name"
    }
}

Assert-Command "docker"
Assert-Command "kubectl"

# 1. Verify Kubernetes cluster reachability
Write-Host "== Checking Kubernetes context ==" -ForegroundColor Cyan
$context = (kubectl config current-context 2>&1)
if ($LASTEXITCODE -ne 0) {
    throw "No active kubectl context found. Create a Kind cluster (kind create cluster --config kind-cluster.yaml) or enable Kubernetes in Docker Desktop."
}
Write-Host "   Context : $context"
kubectl get nodes | Out-Host
if ($LASTEXITCODE -ne 0) {
    throw "Cannot reach Kubernetes API server for context '$context'."
}

# 2. Build Docker images with T3 git build-stamp traceability
if (-not $SkipBuild) {
    Write-Host "`n== Building backend image (tokenhub-backend:$Tag) ==" -ForegroundColor Cyan
    $gitSha = "unknown"; $gitBranch = "unknown"; $gitDirty = "0"
    if (Get-Command git -ErrorAction SilentlyContinue) {
        $shaOut = git -C $BackendDir rev-parse --short HEAD 2>$null
        if ($LASTEXITCODE -eq 0 -and $shaOut) { $gitSha = $shaOut.Trim() }
        $brOut = git -C $BackendDir rev-parse --abbrev-ref HEAD 2>$null
        if ($LASTEXITCODE -eq 0 -and $brOut) { $gitBranch = $brOut.Trim() }
        $dirtyLines = @(git -C $BackendDir status --porcelain -- src/main pom.xml 2>$null)
        $gitDirty = [string]$dirtyLines.Count
    }
    $buildTime = (Get-Date).ToString("yyyy-MM-ddTHH:mm:sszzz")
    Write-Host "   Build stamp: sha=$gitSha branch=$gitBranch dirtySrc=$gitDirty builtAt=$buildTime"

    docker build `
        --build-arg "GIT_SHA=$gitSha" `
        --build-arg "GIT_BRANCH=$gitBranch" `
        --build-arg "GIT_DIRTY=$gitDirty" `
        --build-arg "BUILD_TIME=$buildTime" `
        -t "tokenhub-backend:$Tag" `
        $BackendDir
    if ($LASTEXITCODE -ne 0) { throw "Backend docker build failed." }

    Write-Host "`n== Building frontend image (tokenhub-web:$Tag) ==" -ForegroundColor Cyan
    docker build -t "tokenhub-web:$Tag" $WebDir
    if ($LASTEXITCODE -ne 0) { throw "Frontend docker build failed." }
}

# 3. Load images into Kind cluster if using Kind
if ($context -like "kind-*") {
    $clusterName = $context.Substring(5)
    $kindCmd = (Get-Command kind -ErrorAction SilentlyContinue).Source
    if (-not $kindCmd) {
        $kindCmd = (Get-ChildItem "$env:LOCALAPPDATA\Microsoft\WinGet" -Filter "kind.exe" -Recurse -ErrorAction SilentlyContinue | Select-Object -First 1).FullName
    }
    if ($kindCmd) {
        Write-Host "`n== Loading images into Kind cluster '$clusterName' ==" -ForegroundColor Cyan
        $imagesToLoad = @(
            "tokenhub-backend:$Tag",
            "tokenhub-web:$Tag",
            "mysql:8.0",
            "redis:7.2-alpine",
            "rabbitmq:3.12-management"
        )
        foreach ($img in $imagesToLoad) {
            docker image inspect $img 2>&1 | Out-Null
            if ($LASTEXITCODE -eq 0) {
                # Export single-platform linux/amd64 archive to avoid containerd multi-arch
                # digest errors (`content digest ... not found`) on Docker Desktop.
                $safeName = ($img -replace '[:/\\]', '_')
                $tmpTar = Join-Path $env:TEMP "kind-img-$safeName.tar"
                try {
                    Write-Host "   loading $img (linux/amd64)..."
                    docker save --platform linux/amd64 -o $tmpTar $img
                    if ($LASTEXITCODE -ne 0) { throw "Failed to save $img archive." }
                    & $kindCmd load image-archive $tmpTar --name $clusterName
                    if ($LASTEXITCODE -ne 0) { throw "Failed to load $img into Kind." }
                } finally {
                    if (Test-Path $tmpTar) { Remove-Item -Force $tmpTar -ErrorAction SilentlyContinue }
                }
            }
        }
    }
}

# 4. Apply Namespace, ConfigMap, Secret
Write-Host "`n== Applying base namespace, ConfigMap, Secret ==" -ForegroundColor Cyan
kubectl apply -f (Join-Path $ManifestDir "00-namespace.yaml")
kubectl apply -f (Join-Path $ManifestDir "01-configmap.yaml")
kubectl apply -f (Join-Path $ManifestDir "02-secret.yaml")

# 5. Build mysql-init-sql ConfigMap from the 10 TokenHub migrations in exact order
Write-Host "`n== Generating mysql-init-sql ConfigMap from backend DB migrations ==" -ForegroundColor Cyan
$dbDir = Join-Path $BackendDir "src\main\resources\db"
$migrations = @(
    @{ Key = "01-tokenhub-base-schema.sql";          File = "tokenhub-base-schema.sql" },
    @{ Key = "02-tokenhub-v03-order-unique.sql";     File = "tokenhub-v03-order-unique.sql" },
    @{ Key = "03-tokenhub-v04-order-view.sql";       File = "tokenhub-v04-order-view.sql" },
    @{ Key = "04-tokenhub-v05-domain.sql";           File = "tokenhub-v05-domain.sql" },
    @{ Key = "05-tokenhub-v06-settlement.sql";       File = "tokenhub-v06-settlement.sql" },
    @{ Key = "06-tokenhub-v06-close-order.sql";      File = "tokenhub-v06-close-order.sql" },
    @{ Key = "07-tokenhub-v07-outbox.sql";           File = "tokenhub-v07-outbox.sql" },
    @{ Key = "08-tokenhub-v07-1-outbox-hardening.sql"; File = "tokenhub-v07-1-outbox-hardening.sql" },
    @{ Key = "09-tokenhub-v07-2-deadletter-replay.sql"; File = "tokenhub-v07-2-deadletter-replay.sql" },
    @{ Key = "10-tokenhub-v05-demo.sql";             File = "tokenhub-v05-demo.sql" }
)

$cmArgs = @("create", "configmap", "mysql-init-sql", "-n", $Namespace)
foreach ($m in $migrations) {
    $full = Join-Path $dbDir $m.File
    if (-not (Test-Path $full)) { throw "Missing migration file: $full" }
    $cmArgs += "--from-file=$($m.Key)=$full"
}
$cmArgs += @("--dry-run=client", "-o", "yaml")
$cmYaml = & kubectl @cmArgs
if ($LASTEXITCODE -ne 0) { throw "Failed to render mysql-init-sql ConfigMap." }
$cmYaml | kubectl apply -f -
if ($LASTEXITCODE -ne 0) { throw "Failed to apply mysql-init-sql ConfigMap." }

# 6. Deploy stateful middleware first
Write-Host "`n== Deploying MySQL, Redis, RabbitMQ ==" -ForegroundColor Cyan
kubectl apply -f (Join-Path $ManifestDir "10-mysql.yaml")
kubectl apply -f (Join-Path $ManifestDir "11-redis.yaml")
kubectl apply -f (Join-Path $ManifestDir "12-rabbitmq.yaml")

Write-Host "`n== Waiting for middleware StatefulSets to become Ready ==" -ForegroundColor Cyan
kubectl rollout status statefulset/mysql -n $Namespace --timeout=360s
if ($LASTEXITCODE -ne 0) { throw "MySQL StatefulSet failed to become ready." }
kubectl rollout status statefulset/redis -n $Namespace --timeout=120s
if ($LASTEXITCODE -ne 0) { throw "Redis StatefulSet failed to become ready." }
kubectl rollout status statefulset/rabbitmq -n $Namespace --timeout=180s
if ($LASTEXITCODE -ne 0) { throw "RabbitMQ StatefulSet failed to become ready." }

# 7. Deploy stateless backend & web apps
Write-Host "`n== Deploying TokenHub Backend (2 replicas) & Web (2 replicas) ==" -ForegroundColor Cyan
kubectl apply -f (Join-Path $ManifestDir "20-backend.yaml")
if ($Tag -ne "v0.8.1") {
    kubectl set image deployment/tokenhub-backend "backend=tokenhub-backend:$Tag" -n $Namespace
}
if ($ApplyHpa) {
    kubectl apply -f (Join-Path $ManifestDir "21-backend-hpa.yaml")
}

kubectl apply -f (Join-Path $ManifestDir "30-web.yaml")
if ($Tag -ne "v0.8") {
    kubectl set image deployment/tokenhub-web "web=tokenhub-web:$Tag" -n $Namespace
}
if ($ApplyIngress) {
    kubectl apply -f (Join-Path $ManifestDir "31-ingress.yaml")
}

Write-Host "`n== Waiting for application Deployments to roll out ==" -ForegroundColor Cyan
kubectl rollout status deployment/tokenhub-backend -n $Namespace --timeout=240s
if ($LASTEXITCODE -ne 0) { throw "Backend Deployment rollout failed." }
kubectl rollout status deployment/tokenhub-web -n $Namespace --timeout=120s
if ($LASTEXITCODE -ne 0) { throw "Web Deployment rollout failed." }

Write-Host "`n== Deployment Summary ==" -ForegroundColor Green
kubectl get pods,svc,pdb -n $Namespace -o wide
Write-Host "`nAccess TokenHub UI : http://localhost:30088" -ForegroundColor Green
Write-Host "Health (readiness) : http://localhost:30088/api/actuator/health/readiness" -ForegroundColor Green
Write-Host "Build info         : http://localhost:30088/api/actuator/info" -ForegroundColor Green
