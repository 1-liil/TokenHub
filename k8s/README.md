# TokenHub Kubernetes 部署与云原生实践指南

本目录包含 **TokenHub**（`backend` + `frontend`）在三节点 Kubernetes 集群（1 control-plane + 2 workers）上的完整容器化、编排清单、一键部署与端到端自愈验收脚本。

---

## 1. 集群拓扑与资源清单

```text
Browser (http://localhost:30088)
   │  Kind NodePort 30088 -> Service tokenhub-web:80
   ▼
Deployment: tokenhub-web (2 replicas, 跨 worker / worker2, Nginx 1.25-alpine)
   │  /      -> 静态前端页面
   │  /healthz -> Nginx 自检探针
   │  /api/* -> proxy_pass http://tokenhub-backend:8080/
   ▼
Service: tokenhub-backend (ClusterIP:8080)
   ▼
Deployment: tokenhub-backend (2 replicas, 跨 worker / worker2, PDB minAvailable=1, HPA 2~5)
   ├── StatefulSet: mysql    (MySQL 8.0, 2Gi PVC, mysql_native_password, 10 个 SQL 自动迁移 24 表)
   ├── StatefulSet: redis    (Redis 7.2-alpine, 512Mi PVC, AOF + noeviction)
   └── StatefulSet: rabbitmq (RabbitMQ 3.12-management, 1Gi PVC, vhost=tokenhub, Outbox 异步发放)
```

| 文件 | 作用 |
| :--- | :--- |
| [kind-cluster.yaml](./kind-cluster.yaml) | 本地 1 主 2 从三节点 Kind 集群配置（映射 `127.0.0.1:30088`） |
| [manifests/00-namespace.yaml](./manifests/00-namespace.yaml) | 独立 `tokenhub` 命名空间 |
| [manifests/01-configmap.yaml](./manifests/01-configmap.yaml) | 非敏感配置（服务 DNS、Outbox 租约/轮询参数等） |
| [manifests/02-secret.yaml](./manifests/02-secret.yaml) | 本地/开发凭据模板（生产改由 External Secrets / KMS 注入） |
| [manifests/10-mysql.yaml](./manifests/10-mysql.yaml) | MySQL 8.0 StatefulSet + PVC + 挂载 `mysql-init-sql` ConfigMap |
| [manifests/11-redis.yaml](./manifests/11-redis.yaml) | Redis 7.2 StatefulSet + AOF + `noeviction` 防止秒杀库存/Stream 被 LRU 静默淘汰 |
| [manifests/12-rabbitmq.yaml](./manifests/12-rabbitmq.yaml) | RabbitMQ 3.12 StatefulSet + `fix-rabbitmq-perms` InitContainer 解决 uid 999 卷权限 |
| [manifests/20-backend.yaml](./manifests/20-backend.yaml) | 双副本后端 Deployment + ClusterIP Service + PodDisruptionBudget |
| [manifests/21-backend-hpa.yaml](./manifests/21-backend-hpa.yaml) | HorizontalPodAutoscaler（2~5 副本，目标 CPU 70%） |
| [manifests/30-web.yaml](./manifests/30-web.yaml) | 双副本 Nginx 前端 Deployment + NodePort `30088` Service |
| [manifests/31-ingress.yaml](./manifests/31-ingress.yaml) | 可选 Ingress 模板（集群装有 `ingress-nginx` 时启用） |
| [deploy.ps1](./deploy.ps1) | 一键构建镜像（带 T3 Git 构建戳）、导入 Kind、生成迁移 ConfigMap 并部署 |
| [verify-k8s.ps1](./verify-k8s.ps1) | 端到端验收：拓扑、24 表校验、探针、秒杀→支付→Outbox→MQ→额度发放、Pod 强删零中断自愈 |

---

## 2. 常用操作命令（PowerShell）

```powershell
# 查看集群所有资源与跨节点分布
kubectl get nodes,pods,svc,pdb,hpa -n tokenhub -o wide

# 一键构建并部署（含 HPA）
powershell -NoProfile -ExecutionPolicy Bypass -File ./k8s/deploy.ps1 -ApplyHpa

# 跑完整端到端功能与自愈验收
powershell -NoProfile -ExecutionPolicy Bypass -File ./k8s/verify-k8s.ps1

# 滚动更新查看历史与回滚演练
kubectl rollout history deployment/tokenhub-backend -n tokenhub
kubectl rollout undo deployment/tokenhub-backend -n tokenhub

# 本地端口转发查看 RabbitMQ 管理台 (http://localhost:15672)
kubectl port-forward -n tokenhub svc/rabbitmq 15672:15672
```

访问地址：
- 前端页面：`http://localhost:30088`
- 后端就绪探针：`http://localhost:30088/api/actuator/health/readiness`
- 后端存活探针：`http://localhost:30088/api/actuator/health/liveness`
- T3 构建溯源：`http://localhost:30088/api/actuator/info`

---

## 3. 核心云原生设计要点

1. **探针职责分离 + 与 Outbox 架构对齐**：
   - `livenessProbe` 只检查 `/actuator/health/liveness`（仅 `livenessState`），**不检查 MySQL/Redis/MQ**，避免外部依赖抖动引发全集群级联重启雪崩。
   - `readinessProbe` 检查 `/actuator/health/readiness`（`readinessState + db + redis`），**刻意排除 `rabbit`**——因为 TokenHub 采用 Transactional Outbox 模式，RabbitMQ 短暂不可用时支付事务依然能在 MySQL 提交并暂存 `token_outbox`，若把 `rabbit` 放进 Readiness 会导致全部 Pod 被摘流量，把 MQ 故障放大成全站不可用。
   - `startupProbe` 给予 JVM 冷启动 120s 宽限期，不误杀慢启动实例。
2. **优雅停机与零停机发布**：
   - `Dockerfile` 使用 `exec java ...` 让 JVM 接管 **PID 1**，确保 K8s 下发的 `SIGTERM` 不会被 `sh` 吞掉；
   - `preStop: sleep 8` 给 EndpointSlice / kube-proxy / Nginx 留出摘流窗口，配合 `terminationGracePeriodSeconds: 35` + Spring Boot `server.shutdown=graceful` + `spring.task.scheduling.shutdown.await-termination=true`，让在途 HTTP 请求、RabbitMQ 手动 ACK 事务及 Outbox 批次执行完再退出；
   - Deployment 滚动策略设为 `maxUnavailable: 0, maxSurge: 1`，并配 `PodDisruptionBudget (minAvailable: 1)` 和 `podAntiAffinity` 将双副本打散到 `tokenhub-worker` 和 `tokenhub-worker2`。
3. **容器内存与安全加固**：
   - 镜像多阶段构建（`maven:3.9.9-eclipse-temurin-8` → `eclipse-temurin:8-jre-alpine`），最终后端镜像仅 **110 MB**、前端仅 **23.2 MB**；
   - 后端以非 root 数字 UID `10001` 运行，Drop 全部 Linux Capabilities；
   - JVM 开启 `-XX:+UseContainerSupport -XX:MaxRAMPercentage=75.0 -XX:+ExitOnOutOfMemoryError`，配合容器 `memory.limits: 768Mi`，预留约 192Mi 给 Metaspace / Netty 堆外内存，避免压测时触发 `OOMKilled (137)`。
4. **Redis 驱逐策略对齐业务语义**：
   - Redis 显式配置 `--appendonly yes --maxmemory-policy noeviction`，避免秒杀库存、防重集合与 Redis Stream 在内存逼近上限时被 LRU 静默淘汰。

---

## 4. Kubernetes 落地排查与解决的 4 个典型问题

1. **单机测不出来的生产 Bug：`OutboxDispatcher.lease_owner` 在 K8s 下超长截断**
   - **现象**：支付成功后订单停留在 `PAID`，Outbox 派发持续报 `MysqlDataTruncation: Data too long for column 'lease_owner'`。
   - **根因**：`OutboxDispatcher.buildInstanceId()` 拼接了 `host + "#" + RuntimeMXBean.getName() + "#" + uuid8`，而 Linux JVM 下 `RuntimeMXBean.getName()` 本身是 `<pid>@<host>`，导致 K8s 长 Pod 名（如 `tokenhub-backend-598995587-bsmgm`，32 字符）被重复拼了两遍达到 75 字符，超过 `token_outbox.lease_owner VARCHAR(64)`。
   - **解决**：修复 `buildInstanceId()` 只取 `@` 前的 PID 并安全截断保留尾部唯一 hash（≤ 64 字符），构建 `v0.8.1` 执行零停机滚动更新后，先前积压的 `PENDING` Outbox 自动在 1 秒内自愈派发并完成 `MOCK_SETTLED` 额度发放。
2. **StatefulSet `startupProbe` 默认 1 秒超时引发误杀**
   - **现象**：RabbitMQ 日志已打印 `Server startup complete`，仍被 kubelet 反复重启；MySQL 8.0 首次冷初始化 InnoDB 被 150s 窗口打断导致新建 PVC 数据字典损坏。
   - **根因**：K8s 探针不写 `timeoutSeconds` 时默认仅 `1s`，而 `rabbitmq-diagnostics` 每次拉起短生命周期 Erlang 节点需 ~2s；且 StatefulSet 在 Pod 处于 `0/1` 时不会自动触发 RollingUpdate 重建。
   - **解决**：显式将 `timeoutSeconds` 调至 `10s`、放宽 MySQL 首次初始化 `failureThreshold`，并重建 Pod 应用新 Revision 后立刻稳定 `1/1 Running`。
3. **Spring 拦截器与 Profile 适配**
   - `MvcConfig` 原先仅放行 `/actuator/health`，启用 K8s 探针组后 `/actuator/health/liveness` 和 `/readiness` 会被 `LoginInterceptor` 拦成 `401`，需放行 `/actuator/health/**`；`TokenAccountController` 需将 `k8s` 加入 `@Profile`。
4. **Docker Desktop containerd 多架构镜像导入 Kind 报错**
   - `kind load docker-image mysql:8.0` 在启用 containerd image store 的 Docker Desktop 上会因本地缺少 arm64 digest 报 `content digest ... not found`，在 `deploy.ps1` 中改用 `docker save --platform linux/amd64` + `kind load image-archive` 彻底解决。
