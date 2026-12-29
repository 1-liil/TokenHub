# TokenHub — 高并发 AI 模型 Token 套餐交易与额度发放平台

TokenHub 是一个面向 **AI 大模型 Token 额度套餐秒杀、订单支付与异步额度结算** 场景的后端工程系统，覆盖高并发库存防超卖、超时关单与库存回补、基于 **Transactional Outbox + RabbitMQ** 的可靠最终一致性结算、热点查询多级缓存优化，以及完整的 **Docker Compose / Kubernetes 云原生部署与百万级数据压测验收体系**。

---

## 核心架构

<p align="center">
  <img src="./docs/architecture.svg" alt="TokenHub 系统架构图" width="100%" />
</p>

---

## 技术栈

| 分类 | 技术选型 |
| :--- | :--- |
| **后端核心** | Java 8, Spring Boot 2.3, MyBatis-Plus, JdbcTemplate, Redisson, Spring AMQP, Actuator |
| **存储与中间件** | MySQL 8.0 (`InnoDB`), Redis 7.2 (Lua / Stream / Pipeline), RabbitMQ 3.12 (Confirm / DLQ) |
| **前端与网关** | Vue 2, ElementUI, Axios, Nginx 1.25 |
| **容器与编排** | Docker Multi-Stage Build, Docker Compose, Kubernetes (Kind / StatefulSet / HPA / PDB) |
| **测试与压测** | 确定性百万行造数脚本、Python 并发压测套件、端到端功能与故障注入矩阵 |

---

## 核心工程特性

1. **高并发抢购防超卖与双队列职责分离**
   - **抢购链路（Redis Lua + Redis Stream）**：将活动时间窗校验、一人一单判重（Set）、库存扣减（`DECR`）与入队（`XADD`）封装进单个原子 [seckill.lua](./backend/src/main/resources/seckill.lua) 脚本，快速响应请求；后台消费者异步写入 MySQL，并通过 `WHERE stock > 0` 与 `(user_id, activity_id)` 唯一索引双重兜底。
   - **超时关单与库存回补**：未支付订单 15 分钟自动关闭，通过 `FOR UPDATE` + `WHERE status = 'UNPAID'` CAS 解决支付与关单并发冲突；同事务更新订单状态、回补 MySQL 库存并写入 Redis 补偿任务表，保障账实一致。
2. **支付到额度发放的端到端可靠性（Transactional Outbox + RabbitMQ）**
   - 支付事务内原子更新订单状态并写入 `token_outbox`（`Propagation.MANDATORY` 强制校验事务上下文），杜绝“钱已付消息丢”或“消息已发事务回滚”。
   - 后台派发器支持 **30s 租约（lease）+ `lease_epoch` 围栏版本号 CAS**、自适应连批投递、Publisher Confirm + Returns 确认；消费端基于 `token_grant(order_id)` 唯一索引实现业务幂等，**数据库事务提交后再手动 ACK**，异常自动进入延迟重试队列与死信队列（DLQ），并支持独占认领重投。
3. **热点查询缓存专项优化**
   - 活动列表查询改为**单阶段 Redis Pipeline**，将 200 次串行网络往返压缩为 **1 次**。
   - 热点数据采用**逻辑过期 + 异步重建**，冷启动完全未命中场景引入**同 Key `CompletableFuture` 请求合并**（500 并发下避免重复回源雪崩），统一收口 **2s 回源超时预算**并在降级失败时明确返回 `HTTP 503`。
4. **云原生部署与优雅停机**
   - 多阶段 Dockerfile（后端 110 MB / 前端 23 MB，非 root UID `10001` 运行，`exec java` 接管 PID 1）。
   - Kubernetes `liveness` / `readiness` 探针职责分离（Readiness 刻意排除 RabbitMQ，与 Outbox 弱依赖设计对齐），配合 `preStop`、优雅停机、双副本跨节点反亲和与 PDB 实现零中断滚动更新。

---

## 规模化压测与验收数据

在单机全栈容器环境（16 vCPU / 7.63 GiB Docker VM，`innodb_flush_log_at_trx_commit=1`、`sync_binlog=1`）下，基于确定性脚本生成 **100 万订单 / 100 万流水 / 100 万 Outbox / 10 万账户** 底表开展阶梯压测与稳定性验证：

| 指标 | 实测结果 | 说明 |
| :--- | :--- | :--- |
| **混合读写峰值吞吐** | **~2,084 QPS** | 200 并发下 45 个测试单元中位数 |
| **累计压测请求 / 真实支付** | **1,585 万次 / 20.6 万笔** | 含阶梯压测与长稳运行 |
| **账务一致性差错** | **0 重复 / 0 漏发 / 0 差异** | 22 条 SQL 账实一致性断言全部通过 |
| **热点账户行锁边界** | **1,603 vs 185.6 QPS（8.6x）** | 1,000 分散账户 vs 单账户热点对比，定位到 MySQL 单行锁与 `fsync`（17.2 ms）物理瓶颈 |
| **Outbox 消费者扩展** | **92.6 → 199.6 事件/秒（2.2x）** | 供给充足时消费并发 `1 → 4` 吞吐提升 |
| **缓存冷启动故障验证** | **20/20 成功（P50 818 ms）** | 修复前锁超时返回假 200（0/20 成功，3,043 ms）；活动列表 200 RTT → 1 Pipeline |

详细设计文档与压测报告见 [backend/docs](./backend/docs/)。

---

## 目录结构

```text
TokenHub/
├── README.md                  # 项目总览与快速启动
├── docker-compose.yml         # Docker Compose 一键全栈编排
├── backend/                   # Spring Boot 后端源码、Lua 脚本、SQL 迁移、压测脚本与报告
│   ├── Dockerfile             # 多阶段构建（Maven + Temurin JRE 8 Alpine）
│   ├── src/main/resources/db/ # 10 个按序可重放的数据库迁移脚本（24 张表）
│   ├── scripts/               # 构建、隔离环境、百万造数与压测脚本
│   └── docs/                  # 架构设计、可靠性审查、Benchmark 与缓存验收报告
├── frontend/                  # 静态前端（Vue 2 + ElementUI）与 Nginx 容器配置
│   ├── Dockerfile
│   └── nginx.k8s.conf
└── k8s/                       # Kubernetes 清单、Kind 集群配置与自愈验收脚本
    ├── manifests/             # Namespace / ConfigMap / Secret / StatefulSet / Deployment / HPA / Ingress
    ├── deploy.ps1             # 一键构建并部署至 K8s
    └── verify-k8s.ps1         # 端到端链路与 Pod 故障自愈验收
```

---

## 快速启动

### 方式一：Docker Compose 一键运行（推荐）

需要本机已安装 Docker Desktop（或 Docker Engine + Compose v2）：

```bash
docker compose up -d --build
```

启动完成后（首次构建会拉取 Maven 依赖与初始化 MySQL 24 张表，约 1~2 分钟）：

* **前端演示站点**：http://127.0.0.1:8088
* **后端就绪探针**：http://127.0.0.1:8088/api/actuator/health/readiness
* **RabbitMQ 管理台**：http://127.0.0.1:15672 （默认账号 `tokenhub` / `tokenhub_mq_dev`，vhost `tokenhub`）

> 登录演示账号时，点击发送验证码后可通过以下命令从 Redis 查看 6 位验证码：
> ```bash
> docker exec tokenhub-redis redis-cli GET login:code:<手机号>
> ```

停止并清理容器：
```bash
docker compose down -v
```

### 方式二：Kubernetes（Kind / Docker Desktop K8s）部署

详见 [k8s/README.md](./k8s/README.md)，支持一键构建部署与 Pod 强删零中断自愈验收：

```powershell
powershell -NoProfile -ExecutionPolicy Bypass -File ./k8s/deploy.ps1 -ApplyHpa
powershell -NoProfile -ExecutionPolicy Bypass -File ./k8s/verify-k8s.ps1
```

---

## 文档索引

* [超时关单设计方案](./backend/docs/T2-超时关单设计方案.md)
* [RabbitMQ 与 Transactional Outbox 设计](./backend/docs/V0.7-RabbitMQ与TransactionalOutbox.md)
* [V0.7.1 可靠性专项审查报告](./backend/docs/V0.7.1-可靠性专项审查报告.md)
* [V0.7.2 百万级 Benchmark 性能与稳定性测试报告](./backend/docs/V0.7.2-Benchmark规模化性能与稳定性测试报告.md)
* [V0.8 热点查询缓存缺陷修复与最终验收](./backend/docs/V0.8-缺陷修复与最终验收.md)
* [Kubernetes 部署与云原生实践指南](./k8s/README.md)
