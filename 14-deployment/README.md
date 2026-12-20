# 第 14 章 部署与运维

> 所属阶段：阶段三 · 生产实战 ｜ 难度：⭐⭐ ｜ 前置章节：[第 08 章 Checkpoint、Savepoint 与 Exactly-Once](../08-checkpoint/README.md)、[第 13 章 监控与可观测性](../13-observability/README.md)

## 学习目标

学完本章，你将能够：

- 说清 Session 与 Application 两种部署模式的差异，以及 Flink 2.0 移除 per-job 模式后的影响
- 看懂 Flink 2.x 的 `config.yaml` 配置体系与 Docker 的 `FLINK_PROPERTIES`，并通过 REST 验证配置生效
- 说出 Kubernetes 上部署 Flink 的两条路径（Flink Kubernetes Operator 与原生 Kubernetes 模式）及适用场景
- 配置高可用（`high-availability.type: kubernetes`）、Checkpoint / Savepoint 目录与共享对象存储
- 独立完成“Savepoint 停机 → 调整并行度或镜像 → 从 Savepoint 恢复”的标准升级流程
- 列出 GKE 部署的关键组件（Workload Identity、GCS、Secret Manager、Artifact Registry、Ingress）与要点
- 设计“本地构建镜像 → 推送镜像仓库 → 升级 GKE 上的 Flink 作业”的部署流水线

## 本章导读

前几章我们在本地 Docker 集群上提交作业、调优与监控。到了生产环境，问题会变成：**作业怎么上线、怎么升级、怎么扩缩容、挂了怎么恢复、怎么与 Kubernetes / GKE 集成**。本地实验环境本身就是一个 Standalone Session 集群，理解它的配置与生命周期，是走向 Kubernetes 与 GKE 的第一步。本章先讲部署模式与配置体系，再在本地演练 Savepoint 停机与恢复，最后给出 Kubernetes Operator 与 GKE 的架构、关键配置与步骤清单。**GKE 部分为可选进阶内容，需要 GCP 账号并会产生费用，本章不声称任何 GKE 实测结果。**

```mermaid
flowchart LR
    Code["作业代码 / SQL"] --> Image["自定义镜像<br/>flink-labs:2.3.1"]
    Image --> Docker["本地 Docker Compose<br/>Session 集群"]
    Image --> AR["Artifact Registry"]
    AR --> K8s["Kubernetes / GKE<br/>Operator"]
    Docker --> Obj["GCS / S3<br/>Checkpoint / Savepoint / HA"]
    K8s --> Obj
    K8s --> Secret["Secret Manager"]
```

## 核心概念

### 一、部署模式：Session 与 Application

Flink 2.0 起**移除了 per-job 部署模式**，只保留 **Session 模式**与 **Application 模式**：

| 维度 | Session 模式 | Application 模式 | Per-Job 模式（已移除） |
| --- | --- | --- | --- |
| 集群生命周期 | 长期运行，多个作业共享 | 一个集群只服务一个应用，`main()` 在集群内执行 | 一个集群只服务一个作业 |
| 资源隔离 | 弱，作业间争抢 Slot | 强，JM / TM 专属该应用 | 强 |
| 客户端依赖 | 提交后客户端可退出 | 客户端只负责提交，依赖都在集群镜像内 | 客户端生成图并打包依赖 |
| 典型场景 | 实验、交互式 SQL、短作业 | 生产常驻作业（推荐） | 已被 Application 取代 |
| 本地实验环境 | 是（`docker compose` 启动的即 Session 集群） | 需 `flink run-application` 或 Operator | 不支持 |

```mermaid
flowchart TB
    subgraph Session["Session 模式"]
        S_C["Client 提交多个作业"] --> S_JM["共享 JobManager"] --> S_TM["TaskManager（多实例）"]
    end
    subgraph Application["Application 模式"]
        A_C["Client 提交应用"] --> A_JM["专属 JobManager<br/>执行 main() 并生成 JobGraph"] --> A_TM["专属 TaskManager"]
    end
```

### 二、配置体系：config.yaml 与 FLINK_PROPERTIES

Flink 2.x 使用 **`config.yaml`** 取代 1.x 的 `flink-conf.yaml`，位于 `$FLINK_HOME/conf/config.yaml`。YAML 的嵌套层级对应原来的点分配置键：

```yaml
# $FLINK_HOME/conf/config.yaml（示意，嵌套层级对应点分键）
jobmanager:
  rpc:
    address: jobmanager
taskmanager:
  numberOfTaskSlots: 4
state:
  checkpoints:
    dir: file:///opt/flink/checkpoints
  savepoints:
    dir: file:///opt/flink/savepoints
execution:
  checkpointing:
    interval: 10s
```

本地 Docker 环境通过 `FLINK_PROPERTIES` 环境变量注入同一套配置键（见 [docker-compose.yml](../docker/docker-compose.yml)）。优先级一般为：命令行 `-D key=value` → `config.yaml` → 默认值；SQL Client 的 `SET` 只影响当前会话 / 作业。

| 配置键 | 本地实验值 | 作用 |
| --- | --- | --- |
| `jobmanager.rpc.address` | `jobmanager` | TM 连接 JM 的地址 |
| `jobmanager.memory.process.size` | `1600m` | JobManager 进程总内存 |
| `taskmanager.numberOfTaskSlots` | `4` | 每个 TM 的 Slot 数 |
| `taskmanager.memory.process.size` | `2048m` | TaskManager 进程总内存 |
| `rest.bind-address` | `0.0.0.0` | REST / Web UI 监听地址 |
| `state.checkpoints.dir` / `state.savepoints.dir` | `file:///opt/flink/checkpoints` / `.../savepoints` | Checkpoint 与 Savepoint 目录 |
| `execution.checkpointing.interval` / `.mode` | `10s` / `EXACTLY_ONCE` | Checkpoint 间隔与语义 |
| `fs.default-scheme` | `file:///` | 默认文件系统 |

### 三、Standalone 与 Docker 本地部署

本地实验环境是 Docker Compose 编排的 Standalone Session 集群：`jobmanager`（8081 Web UI / REST、6123 RPC）、`taskmanager`（4 Slot、2 GB 内存，内部指标端口 9249）、`kafka`（宿主机 `localhost:9092` / 容器内 `kafka:29092`）；可选 `docker compose --profile monitoring up -d` 启动 Prometheus（9090）与 Grafana（3000，admin / admin）。自定义镜像 `flink-labs:2.3.1` 基于 `flink:2.3.1-scala_2.12-java17`，补充了 `flink-sql-connector-kafka-5.1.0-2.3.jar` 与 `flink-metrics-prometheus-2.3.1.jar`。挂载关系与更多命令见 [docker/README.md](../docker/README.md)。

```bash
cd docker
docker compose up -d --build
docker compose exec jobmanager ./bin/flink list -r
```

### 四、高可用（HA）与持久化目录

生产环境需要高可用：多个 JobManager 副本通过 Leader 选举选主，作业元数据写入共享存储，TaskManager 在新主选出后重新连接并从最近一次成功 Checkpoint 恢复。

| 组件 | 作用 | 常见选择 |
| --- | --- | --- |
| HA 服务类型 | 选主与连接信息 | `high-availability.type: kubernetes`（K8s 常用）或 `zookeeper` |
| HA 元数据目录 | 存放 JobManager 元数据 | `high-availability.storageDir: gs://bucket/ha` |
| Checkpoint / Savepoint 目录 | 状态快照与用户快照 | `state.checkpoints.dir` / `state.savepoints.dir`，如 `gs://bucket/...` |
| 文件系统插件 | 访问对象存储 | GCS / S3 / HDFS 插件需随镜像提供 |

Kubernetes 场景典型配置（键名同样用于 `flinkConfiguration` 或 `config.yaml`）：

```yaml
high-availability.type: kubernetes
high-availability.storageDir: gs://my-flink-bucket/ha
state.checkpoints.dir: gs://my-flink-bucket/checkpoints
state.savepoints.dir: gs://my-flink-bucket/savepoints
execution.checkpointing.interval: 60s
execution.checkpointing.mode: EXACTLY_ONCE
kubernetes.cluster-id: flink-orders
kubernetes.namespace: flink-prod
```

> HA 需要多 JobManager 副本、共享存储可用且具备读写权限，以及正确的 ServiceAccount / RBAC；具体字段以官方 HA 文档与 Operator 文档为准。

### 五、Kubernetes 部署：原生模式与 Flink Kubernetes Operator

```mermaid
flowchart TB
    subgraph K8s["Kubernetes 集群"]
        CRD["FlinkDeployment CRD<br/>声明镜像、并行度、配置"]
        Op["Flink Kubernetes Operator<br/>控制器"]
        JM["JobManager Deployment / Service"]
        TM["TaskManager Deployment"]
        HA["HA 元数据 / 选主"]
    end
    CRD --> Op
    Op --> JM
    Op --> TM
    JM <--> HA
    JM --> TM
```

**1. 原生 Kubernetes 模式**：由 Flink 自带命令行直接向 Kubernetes API 创建 JM / TM Pod，支持 Session 与 Application 模式。需要准备：ServiceAccount 与 RBAC（创建、监听、删除 Pod / ConfigMap / Service 等）、ConfigMap（`config.yaml`）、PVC 或对象存储（Checkpoint / Savepoint / HA 元数据）、包含作业 Jar 与文件系统插件的镜像。常见入口包括 `flink kubernetes` 子命令与 `flink run-application -t kubernetes-application`（具体子命令以 `./bin/flink --help` 与官方 Native Kubernetes 文档为准）。关键配置键：`kubernetes.cluster-id`、`kubernetes.namespace`、`kubernetes.container.image`、`kubernetes.service-account`。

**2. Flink Kubernetes Operator（推荐）**：通过 `FlinkDeployment` CRD 声明式管理 JobManager、TaskManager、Savepoint、升级与高可用。`job.upgradeMode` 支持 `stateless`、`savepoint`、`last-state`（依赖最近 Checkpoint / HA 元数据）；可修改 `spec`（如 `savepointTriggerNonce`）触发 Savepoint，通过 `job.state` 控制运行 / 暂停。

```yaml
apiVersion: flink.apache.org/v1beta1
kind: FlinkDeployment
metadata:
  name: orders-job
  namespace: flink-prod
spec:
  image: REGION-docker.pkg.dev/PROJECT_ID/flink/flink-labs:2.3.1
  flinkVersion: v2_3          # 需所用 Operator 版本支持，以 Operator 文档为准
  serviceAccount: flink
  flinkConfiguration:
    taskmanager.numberOfTaskSlots: "4"
    state.checkpoints.dir: gs://my-flink-bucket/checkpoints
    state.savepoints.dir: gs://my-flink-bucket/savepoints
    high-availability.type: kubernetes
    high-availability.storageDir: gs://my-flink-bucket/ha
    execution.checkpointing.interval: 60s
  jobManager:
    resource: {memory: "2048m", cpu: 1}
  taskManager:
    resource: {memory: "4096m", cpu: 2}
  job:
    jarURI: local:///opt/flink/usrlib/flink-labs-1.0.0.jar
    entryClass: com.flinkdocs.ch08.CheckpointDemoJob
    args: ["kafka:29092", "gs://my-flink-bucket/checkpoints"]
    parallelism: 4
    upgradeMode: savepoint
```

常用命令（需要可用的 Kubernetes 集群，本章不要求本地执行）：

```bash
kubectl get flinkdeployments -n flink-prod
kubectl describe flinkdeployment orders-job -n flink-prod
kubectl get pods -n flink-prod -l app=orders-job
kubectl logs -n flink-prod deploy/orders-job-jobmanager
```

| 维度 | 原生 Kubernetes 模式 | Flink Kubernetes Operator |
| --- | --- | --- |
| 使用方式 | `flink` CLI + 配置文件 | `kubectl apply` 声明式 CRD |
| 升级与 Savepoint | 手工触发与编排 | `upgradeMode` 自动触发 Savepoint 并恢复 |
| HA / 故障自愈 | 需自行配置与运维 | 内置调谐与状态观测 |
| 适用场景 | 简单场景、已有平台封装 | 生产推荐、多作业统一管理 |

### 六、GKE 部署实践（可选进阶）

> **说明**：以下内容需要 GCP 账号、GKE 集群与 API 配额，**会产生费用**；本课程仅提供架构、关键配置与步骤清单，未在 GKE 上实测，字段与权限以官方文档为准。配套 manifests 与 Helm values 见本章 `gke/` 目录（可选）。

```mermaid
flowchart LR
    GH["GitHub Actions /<br/>Cloud Build"] --> AR["Artifact Registry"] --> Op["Flink Kubernetes Operator"]
    Op --> FD["FlinkDeployment"]
    FD --> JM["JobManager Pod"]
    FD --> TM["TaskManager Pod"]
    SM["Secret Manager"] --> ES["External Secrets Operator / CSI"] --> KSecret["Kubernetes Secret"]
    KSecret --> JM
    KSecret --> TM
    JM --> GCS["Cloud Storage<br/>gs://bucket/..."]
    TM --> GCS
    WI["Workload Identity<br/>GSA 绑定 KSA"] --> GCS
    TM --> SQL["Cloud SQL"]
    Ingress["Ingress / LoadBalancer + TLS"] --> JM
```

- **集群与节点池**：GKE Standard 对节点池与权限更可控；Autopilot 对 hostPath、特权容器等有限制，使用 Operator 前需对照文档确认。为 Flink 单独建节点池，配置资源 `requests/limits`（Operator 的 `jobManager.resource` / `taskManager.resource`），独立命名空间与 `ResourceQuota`。
- **镜像与 Artifact Registry**：固定基础镜像版本，作业 Jar 放在 `/opt/flink/usrlib/`（对应 `local://`），镜像包含 GCS 文件系统插件（`flink-gs-fs-hadoop`）与所需连接器，Tag 使用不可变版本号。

```bash
gcloud auth configure-docker REGION-docker.pkg.dev
docker build -t REGION-docker.pkg.dev/PROJECT_ID/flink/flink-labs:2.3.1 docker/
docker push REGION-docker.pkg.dev/PROJECT_ID/flink/flink-labs:2.3.1
```

- **Workload Identity 与 GCS**：用 KSA 绑定 GSA，避免挂载长期密钥；GCS 插件通过 GKE metadata server 获取凭据访问 `gs://` 路径（认证细节以 Flink Filesystem 与 GCS connector 文档为准）。

```bash
gcloud iam service-accounts create flink-gsa --display-name="Flink GCS access"
gcloud storage buckets create gs://my-flink-bucket --location=asia-east1
gcloud storage buckets add-iam-policy-binding gs://my-flink-bucket \
  --member="serviceAccount:flink-gsa@PROJECT_ID.iam.gserviceaccount.com" --role="roles/storage.objectAdmin"
gcloud iam service-accounts add-iam-policy-binding flink-gsa@PROJECT_ID.iam.gserviceaccount.com \
  --member="serviceAccount:PROJECT_ID.svc.id.goog[flink-prod/flink]" --role="roles/iam.workloadIdentityUser"
kubectl annotate serviceaccount flink -n flink-prod \
  iam.gke.io/gcp-service-account=flink-gsa@PROJECT_ID.iam.gserviceaccount.com
```

- **密钥管理**：用 Secret Manager 保存 Kafka / 数据库 / 证书口令，通过 External Secrets Operator 或 Secrets Store CSI Driver 同步为 Kubernetes Secret 或挂载文件，再以环境变量 / 文件注入 Pod；GSA 仅授予 `roles/secretmanager.secretAccessor`（按需收窄到具体 Secret）。
- **存储与暴露**：Checkpoint / Savepoint / HA 元数据放 GCS 并设生命周期清理；维表 / 结果库用 Cloud SQL；Web UI / REST 经 Ingress 或 LoadBalancer + TLS 暴露，仅内网或加认证代理；日志与指标接入 Cloud Logging 与 Prometheus / Grafana。
- **扩缩容与弹性**：修改 `job.parallelism`、`taskManager.replicas` 或镜像 Tag 后，Operator 按 `upgradeMode`（建议 `savepoint`）触发 Savepoint、取消旧作业并从 Savepoint 恢复；并行度变化会触发状态重分布，不能像无状态服务那样直接对 TM 套 HPA。Flink 自适应调度（`jobmanager.scheduler: adaptive`）与较新版本 Operator 的 Autoscaler 可做弹性，使用前确认版本支持与限制。
- **CI/CD**：Git 推送 → 单元测试（`mvn test`）→ 构建并推送镜像 → 更新 `FlinkDeployment` 镜像 Tag / Helm values（`kubectl apply -k`、`helm upgrade` 或 GitOps）→ Operator 触发 Savepoint 滚动升级 → 验证作业 `RUNNING`、Checkpoint 正常。

**GKE 步骤清单**：

1. 选择 GCP 项目并启用 GKE、Artifact Registry、Cloud Storage、Secret Manager API；
2. 创建 GKE 集群与 Flink 专用节点池；创建 GCS Bucket（`ha/`、`checkpoints/`、`savepoints/`）；
3. 创建 GSA 并完成 Workload Identity 绑定，授予 Bucket 最小权限；创建命名空间 `flink-prod`、ServiceAccount `flink` 并打注解；
4. 通过官方 Helm chart 安装 Flink Kubernetes Operator（chart 地址随版本变化，见 Operator 文档）；
5. 配置 Secret Manager 与 External Secrets Operator 同步凭据；构建并推送包含作业 Jar 与 GCS 插件的镜像；
6. 应用 `FlinkDeployment`（参考 `gke/` 目录清单），确认 JM / TM 与 Checkpoint 正常；
7. 演练升级（修改镜像 Tag 或并行度），验证 Savepoint 自动触发与恢复；
8. 实验结束后删除 `FlinkDeployment`、集群、Bucket 与镜像，避免持续计费。

## 原理深入

### 1. 作业从提交到运行：组件如何协作

```mermaid
sequenceDiagram
    participant C as Client
    participant D as Dispatcher
    participant JM as JobMaster
    participant RM as ResourceManager
    participant TM as TaskManager
    C->>C: 生成 StreamGraph → JobGraph
    C->>D: 提交 JobGraph
    D->>JM: 创建 JobMaster
    JM->>JM: 构建 ExecutionGraph
    JM->>RM: 请求 Slot
    RM->>TM: 分配 Slot
    TM-->>JM: Slot 就绪
    JM->>TM: 部署 Task
    TM-->>JM: 状态汇报 / Checkpoint 完成
```

- **Session 模式**：Dispatcher 常驻，接收多个 JobGraph，每个作业一个 JobMaster；
- **Application 模式**：`main()` 在 JobManager 容器内执行，生成 JobGraph 后交给本地 Dispatcher / JobMaster，客户端不参与图生成，镜像必须包含全部依赖；
- **Operator 模式**：Operator 创建 JM / TM 的 Deployment 与 Service，并监听 CRD 变化执行升级、Savepoint 与恢复。

```mermaid
flowchart LR
    JM["JobManager<br/>调度与资源申请"] -->|"部署并行度 2 的 Task"| TM1
    subgraph TM1["TaskManager-1（4 个 Slot）"]
        SL0["Slot 0<br/>Source[0] → Map[0] → Sink[0]"]
        SL1["Slot 1<br/>Source[1] → Map[1] → Sink[1]"]
        SL2["Slot 2<br/>空闲"]
        SL3["Slot 3<br/>空闲"]
    end
    TM2["TaskManager-2（4 个 Slot）<br/>当前无作业"] -.->|"可接收新作业的 Slot"| SL2
```

> 同一个作业的不同算子并行实例通过 **Slot Sharing** 共享 Slot，因此该并行度为 2 的作业只占用 2 个 Slot，而不是每个算子各占 2 个。

### 2. Savepoint 停机、升级与恢复

Savepoint 是**用户主动触发的一致性快照**，与 Checkpoint 的定时容错生命周期解耦，可用于停机、升级、扩缩容和迁移。

```mermaid
flowchart LR
    A["作业运行中"] --> B["触发 Savepoint<br/>写入 state.savepoints.dir"]
    B --> C["停止作业<br/>flink stop"]
    C --> D["修改镜像 / 并行度 / 配置"]
    D --> E["从 Savepoint 恢复<br/>flink run -s / SQL SET"]
    E --> F["状态按 KeyGroup 重分布<br/>Kafka 位点恢复"]
```

- **状态映射依赖 Operator UID**：有状态算子必须显式设置 `uid()`（DataStream 用 `.uid("...")`），否则拓扑变化后默认 UID 改变，Savepoint 无法映射状态；
- **并行度可调整**：Keyed State 按 KeyGroup 组织，恢复时可在不超过最大并行度范围内重新分布；
- **恢复必须“先设置、后提交”**：SQL 需在 `INSERT` 之前 `SET 'execution.savepoint.path' = 'file:///...'`；CLI 使用 `flink run -s <savepoint-path>`；
- **恢复失败保护**：默认不允许有未映射状态，确认移除算子时才使用 `--allowNonRestoredState`（SQL 对应 `execution.savepoint.ignore-unclaimed-state`）。

### 3. 高可用与故障恢复

- JobManager 多副本通过 `high-availability.type` 指定的 HA 服务选主，`high-availability.storageDir` 存放作业元数据；
- 主 JM 故障后，新主读取元数据，TaskManager 重新注册，作业从最近成功的 Checkpoint 恢复；
- 若 HA 配置不完整（无共享存储、无多副本、权限不足），JobManager 重启后作业无法自动恢复；
- Kubernetes 下 HA 依赖 ServiceAccount 对 ConfigMap / Pod 等资源的权限，以及 GCS / S3 的读写权限。

## 动手实验

> 实验 1、2 在本地 Docker 环境完成，可直接复制执行；实验 3 为可选的 GKE 演练清单。

### 实验 1：查看并验证本地部署配置

**目的**：确认本地 Session 集群的部署形态与关键配置已生效。

```bash
cd docker
docker compose up -d --build
docker compose ps

# 通过 REST 查看集群生效配置（无需登录，说明本地环境未开启认证）
curl -s http://localhost:8081/jobmanager/config

# 查看运行中的作业
docker compose exec jobmanager ./bin/flink list -r
```

预期结果：`jobmanager`、`taskmanager`、`kafka`（healthy）均为 `Up`；`/jobmanager/config` 中可见 `taskmanager.numberOfTaskSlots: 4`、`state.checkpoints.dir: file:///opt/flink/checkpoints`、`state.savepoints.dir: file:///opt/flink/savepoints`、`execution.checkpointing.interval: 10s` 等；Web UI <http://localhost:8081> 的 Overview 中 `Task Slots` 为 4。

### 实验 2：Savepoint 停机 → 调整并行度 → 从 Savepoint 恢复

**目的**：掌握生产升级的标准动作，使用 [02-kafka-savepoint-job.sql](../sql-labs/08-checkpoint/02-kafka-savepoint-job.sql)（Kafka 源 + 按用户累计订单数 / 金额）。

```bash
cd docker

# 1) 创建主题并交互式生产 3 条 JSON 订单（输入后回车，Ctrl+C 退出）
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:29092 --create --if-not-exists \
  --topic orders-input --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server localhost:29092 --topic orders-input
```

依次输入 3 条 JSON：`{"order_id":1,"user_id":"alice","amount":100.00,"status":"PAID"}`、`{"order_id":2,"user_id":"bob","amount":50.00,"status":"PAID"}`、`{"order_id":3,"user_id":"alice","amount":20.00,"status":"PAID"}`。

```bash
# 2) 后台提交 SQL 作业并记录 Job ID
docker compose exec -T jobmanager ./bin/sql-client.sh \
  -Dexecution.attached=false -f /opt/sql-labs/08-checkpoint/02-kafka-savepoint-job.sql
docker compose exec jobmanager ./bin/flink list -r
docker compose logs --tail=50 taskmanager | grep 'alice\|bob'
# 预期看到类似 +I[alice, 2, 120.00]、+I[bob, 1, 50.00]

# 3) 触发 Savepoint 并停止作业
docker compose exec jobmanager ./bin/flink stop \
  --savepointPath file:///opt/flink/savepoints <job-id>
# 预期输出 Savepoint completed. Path: file:///opt/flink/savepoints/savepoint-xxxx
# 宿主机 docker/savepoints/ 下出现对应 savepoint-xxxx 目录（含 _metadata）
```

```bash
# 4) 进入交互式 SQL Client 恢复
docker compose exec jobmanager ./bin/sql-client.sh
```

在**同一条 INSERT 之前**先设置 Savepoint 路径，再执行与原脚本相同的表定义与查询（可粘贴原脚本内容，在最前面加 `SET`）：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.attached' = 'false';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxx';

-- 之后粘贴 02-kafka-savepoint-job.sql 中的 CREATE TABLE 与 INSERT INTO 语句
```

**验证状态延续**：再发送一条 alice 的已支付订单 `{"order_id":4,"user_id":"alice","amount":30.00,"status":"PAID"}`，预期 TaskManager 输出中 alice 的累计值在恢复值上继续累加（如 `count=3, total=150.00`），而不是从 0 开始。

**扩缩容演练**：停止并触发新的 Savepoint 后，在恢复脚本中增加 `SET 'parallelism.default' = '2';` 再从 Savepoint 恢复，预期作业以并行度 2 运行且累计结果连续。完成后用 `docker compose exec jobmanager ./bin/flink cancel <job-id>` 取消作业。

### 实验 3（可选）：GKE 部署演练

按第六节步骤清单在个人 GCP 项目完成一次 `FlinkDeployment` 部署与升级演练。本实验**不在本地验证**，需要 GCP 账号与费用预算；清单参考本章 `gke/` 目录。验收标准：`kubectl get flinkdeployment` 为 `RUNNING`，Web UI 可见作业与 Checkpoint，修改镜像 Tag 后 Operator 触发 Savepoint 并完成升级；结束后清理 GKE 集群、Bucket、镜像与 LoadBalancer。

## 最佳实践 / 进阶技巧

| 主题 | 建议 |
| --- | --- |
| 部署模式 | 生产作业优先 Application 模式；本地实验与临时 SQL 用 Session 模式 |
| 作业编排 | 生产优先 Flink Kubernetes Operator，一个作业一个 `FlinkDeployment` |
| 镜像 | 固定基础镜像与依赖版本；不可变 Tag；作业 Jar 放 `/opt/flink/usrlib/` |
| 配置与密钥 | 关键配置外置到 `flinkConfiguration` / ConfigMap；敏感信息用 Secret，禁止写入镜像 |
| 存储 | Checkpoint / Savepoint / HA 元数据统一放对象存储，配置生命周期清理旧文件 |
| 升级 | 使用 `upgradeMode: savepoint`；升级前手工 Savepoint 并验证恢复；保留回滚镜像 |
| 资源、高可用与安全 | requests / limits 合理设置，Slot 数与 TM 内存匹配；开启 HA 并演练切换；REST / UI 不裸露公网（第 15 章） |
| 可观测性 | 接入 Prometheus / Grafana 与集中日志，为 Checkpoint 失败、重启与延迟配置告警（第 13 章） |
| CI/CD | 构建即测试、镜像扫描、GitOps 管理清单、升级后校验作业与 Checkpoint |

## 常见坑与排查

| 现象 | 可能原因 | 定位与解决 |
| --- | --- | --- |
| Application 模式提交报 `ClassNotFoundException` | 镜像中没有作业 Jar，或 `jarURI` / `entryClass` 写错 | 检查 `/opt/flink/usrlib/` 与 `local://` 路径；确认主类全限定名 |
| Operator 调谐失败、Pod 一直 Pending | ServiceAccount / RBAC 缺失、资源不足、镜像拉取失败 | `kubectl describe flinkdeployment`、`kubectl describe pod` 看 Events |
| Checkpoint 写 GCS 报权限或文件系统错误 | Workload Identity 未绑定、GSA 缺 Bucket 权限、镜像缺 GCS 插件 | 检查 KSA 注解、GSA IAM、Pod 日志与插件 Jar |
| JM 重启后作业未自动恢复 | 未配置 HA，或 `high-availability.storageDir` 不可共享 / 不可写 | 检查 HA 配置、JM 副本数、ServiceAccount 权限与存储路径 |
| `flink stop` 报 Savepoint 路径错误 | 未配置 `state.savepoints.dir` 或目录不可写 | 显式传 `--savepointPath file:///opt/flink/savepoints`；检查挂载权限 |
| SQL 从 Savepoint 恢复后状态从 0 开始 | 未在 INSERT 之前设置 `execution.savepoint.path`，或路径拼写错误 | 确认 `SET` 在提交前执行；核对 `savepoint-xxxx` 路径 |
| 升级后恢复失败，报状态无法映射 | 修改了算子 UID / 拓扑、并行度超过最大并行度、状态类型不兼容 | 保持 UID 与拓扑稳定；先用 Savepoint 验证；必要时 `--allowNonRestoredState` 并评估丢状态风险 |
| Operator 升级卡在 savepoint 阶段 | Savepoint 超时（反压、状态大、Checkpoint 异常） | 查看 FlinkDeployment status 与 JM 日志；先修复 Checkpoint 与反压 |
| GKE Autopilot 下 Operator 异常 / 费用增长 | Autopilot 对特权容器、hostPath 有限制；忘记删除云资源 | 对照 Operator 文档调整或改用 Standard；建立清理清单与 GCS 生命周期规则 |

## 本章小结

- Flink 2.x 只保留 **Session** 与 **Application** 两种部署模式，per-job 模式已移除；生产常驻作业优先 Application 模式。
- Flink 2.x 使用 **`config.yaml`** 取代 `flink-conf.yaml`；本地 Docker 通过 `FLINK_PROPERTIES` 注入同一套配置键，可用 `/jobmanager/config` 验证。
- Kubernetes 上有 **原生 Kubernetes 模式**与 **Flink Kubernetes Operator**；后者以 `FlinkDeployment` CRD 声明式管理 JM / TM、Savepoint、升级与 HA，是生产推荐方案。
- 高可用需要 `high-availability.type: kubernetes`、`high-availability.storageDir`、共享 Checkpoint / Savepoint 目录、多 JM 副本与正确的 RBAC。
- 升级与扩缩容的标准动作：**Savepoint → 停止 → 修改配置 / 镜像 / 并行度 → 从 Savepoint 恢复**，并保持算子 UID 稳定。
- GKE 实践的关键组件是 Workload Identity、GCS、Secret Manager、Artifact Registry、Ingress 与 Operator；该部分为可选进阶，需要 GCP 账号并产生费用。

## 自测题

1. **选择题**：Flink 2.x 支持的部署模式是？
   A. Session、Per-Job、Application　B. Session、Application　C. Per-Job、Application　D. 仅 Application
2. **选择题**：在 Kubernetes 上配置高可用，以下哪组配置是必需的？
   A. `high-availability.type: kubernetes` 与 `high-availability.storageDir: gs://...`
   B. `state.backend.type: hashmap` 与 `taskmanager.numberOfTaskSlots: 4`
   C. `rest.bind-address: 0.0.0.0` 与 `fs.default-scheme: file:///`
   D. `metrics.reporter.prom.port: 9249` 与 `execution.checkpointing.mode: EXACTLY_ONCE`
3. **简答题**：Session 模式与 Application 模式的核心区别是什么？为什么生产更推荐 Application 模式？
4. **简答题**：从 Savepoint 恢复时，为什么“先设置 `execution.savepoint.path`，再执行 INSERT”很重要？顺序反了会怎样？
5. **操作题**：写出把本地 Docker 集群中运行中的 SQL 作业“停止并生成 Savepoint，再以并行度 2 从 Savepoint 恢复”的关键命令或 SQL 配置。
6. **设计题**：描述一条从本地代码提交到 GKE 上 Flink 作业滚动升级的 CI/CD 流水线（含镜像构建、推送、部署与验证）。

<details>
<summary>参考答案</summary>

1. **B**。Flink 2.0 移除了 per-job 部署模式，只保留 Session 与 Application 模式。
2. **A**。HA 需要指定 HA 服务类型与共享的元数据存储目录。
3. Session 模式是多个作业共享长期运行的集群，资源隔离弱，适合实验、交互式查询与短作业；Application 模式一个集群只运行一个应用，`main()` 在集群内执行，JM / TM 专属该应用，资源隔离好、客户端不参与图生成，更适合生产常驻作业。
4. `execution.savepoint.path` 只在**提交作业时**被读取。若先执行 INSERT，作业已经以空状态启动并提交，之后再设置不会生效，表现为状态从 0 开始、无法接续历史状态。
5. 停止并生成 Savepoint：`docker compose exec jobmanager ./bin/flink stop --savepointPath file:///opt/flink/savepoints <job-id>`；恢复时在 SQL Client 中先执行 `SET 'execution.savepoint.path' = 'file:///opt/flink/savepoints/savepoint-xxxx';` 与 `SET 'parallelism.default' = '2';`，再执行与原来相同的 CREATE TABLE / INSERT 语句。
6. 示例：推送代码触发 CI → `mvn test` → 构建镜像并打不可变 Tag → 推送 Artifact Registry → 更新 `FlinkDeployment` 的 `spec.image`（或 Helm values）并提交到 GitOps 仓库 → Operator 按 `upgradeMode: savepoint` 触发 Savepoint、停止旧作业、从 Savepoint 恢复新版本 → 校验 `FlinkDeployment` 为 RUNNING、Checkpoint 成功、关键指标与业务数据正常，异常时回滚镜像 Tag。

</details>

## 官方参考

- Flink 2.3 文档 · 部署概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/>
- Flink 2.3 文档 · 配置：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/>
- Flink 2.3 文档 · Standalone 部署（Docker）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/standalone/docker/>
- Flink 2.3 文档 · Native Kubernetes：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/resource-providers/native_kubernetes/>
- Flink Kubernetes Operator 文档：<https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/>
- GKE 文档 · Workload Identity：<https://cloud.google.com/kubernetes-engine/docs/how-to/workload-identity>
