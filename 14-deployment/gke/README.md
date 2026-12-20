# GKE 部署清单（可选进阶）

本目录是 [第 14 章 部署与运维](../README.md) “GKE 部署实践”一节的配套示例清单。

> **重要说明**：以下文件为**教学示例**，未在真实 GKE 集群上验证；需要 GCP 账号、GKE 集群与相应 API，**会产生费用**。不同版本的 Flink Kubernetes Operator 对 `flinkVersion`、CRD 字段与默认行为可能不同，请以官方文档为准，并在实验结束后清理资源。

## 文件说明

| 文件 | 作用 |
| --- | --- |
| `Dockerfile` | 基于 `flink:2.3.1-scala_2.12-java17` 构建生产镜像：加入 Kafka SQL 连接器、Prometheus Reporter、GCS 文件系统插件与实验 Jar |
| `00-namespace-sa.yaml` | 创建命名空间 `flink-prod` 与 ServiceAccount `flink`（带 Workload Identity 注解） |
| `01-flinkdeployment.yaml` | Flink Kubernetes Operator 的 `FlinkDeployment` 示例：JM/TM 资源、GCS Checkpoint/Savepoint/HA、Prometheus 指标、`upgradeMode: savepoint` |
| `02-external-secret.yaml` | 可选：用 External Secrets Operator 把 GCP Secret Manager 的密钥同步为 Kubernetes Secret |

## 使用步骤

以下命令中的 `REGION`、`PROJECT_ID`、`CLUSTER_NAME`、`my-flink-bucket` 均需替换为真实值。

### 1. 构建并推送镜像

```bash
# 在仓库根目录先打包 Java 实验 Jar
cd java-labs
mvn -q clean package -DskipTests
cd ..

# 配置 Docker 登录 Artifact Registry 并构建推送
gcloud auth configure-docker REGION-docker.pkg.dev
docker build -f 14-deployment/gke/Dockerfile \
  -t REGION-docker.pkg.dev/PROJECT_ID/flink/flink-labs:2.3.1 .
docker push REGION-docker.pkg.dev/PROJECT_ID/flink/flink-labs:2.3.1
```

### 2. 准备 GCS、Workload Identity 与命名空间

```bash
# 创建 Bucket（Checkpoint / Savepoint / HA 元数据）
gcloud storage buckets create gs://my-flink-bucket --location=asia-east1

# 创建 GSA 并授予 Bucket 权限
gcloud iam service-accounts create flink-gsa --display-name="Flink GCS access"
gcloud storage buckets add-iam-policy-binding gs://my-flink-bucket \
  --member="serviceAccount:flink-gsa@PROJECT_ID.iam.gserviceaccount.com" \
  --role="roles/storage.objectAdmin"

# 允许 KSA flink-prod/flink 模拟 GSA（Workload Identity）
gcloud iam service-accounts add-iam-policy-binding \
  flink-gsa@PROJECT_ID.iam.gserviceaccount.com \
  --member="serviceAccount:PROJECT_ID.svc.id.goog[flink-prod/flink]" \
  --role="roles/iam.workloadIdentityUser"

# 应用命名空间与 ServiceAccount
kubectl apply -f 14-deployment/gke/00-namespace-sa.yaml
```

### 3. 安装 Flink Kubernetes Operator

按官方文档使用 Helm 安装 Operator（chart 仓库地址与版本以官方文档为准）：

<https://nightlies.apache.org/flink/flink-kubernetes-operator-docs-main/>

### 4. 部署作业

修改 `01-flinkdeployment.yaml` 中的镜像、Bucket 与 `flinkVersion` 后应用：

```bash
kubectl apply -f 14-deployment/gke/01-flinkdeployment.yaml

# 观察状态
kubectl get flinkdeployments -n flink-prod
kubectl get pods -n flink-prod
kubectl describe flinkdeployment wordcount-job -n flink-prod

# 查看 JobManager 日志
kubectl logs -n flink-prod deploy/wordcount-job-jobmanager
```

预期结果：`FlinkDeployment` 状态为 `RUNNING`，JobManager / TaskManager Pod 正常运行，作业完成或运行中，Checkpoint 目录在 GCS 下可见。

### 5. 升级演练

修改 `01-flinkdeployment.yaml` 中的 `spec.job.parallelism`（例如从 `2` 改为 `4`）或镜像 Tag，再次 `kubectl apply`：

- Operator 会按 `upgradeMode: savepoint` 触发 Savepoint；
- 停止旧作业并从 Savepoint 恢复新配置；
- 通过 `kubectl describe flinkdeployment` 与 JobManager 日志确认升级过程。

### 6. 清理资源

```bash
kubectl delete -f 14-deployment/gke/01-flinkdeployment.yaml
gcloud storage rm -r gs://my-flink-bucket
# 按需删除 Artifact Registry 镜像、GSA、GKE 集群与节点池
```

## 与第 14 章正文的对应关系

- 架构图、组件职责与参数说明：见 [第 14 章](../README.md) “六、GKE 部署实践（可选进阶）”
- 生产上线检查清单与常见坑：见 [第 14 章](../README.md) “最佳实践 / 常见坑与排查”
- 本地 Docker 环境：见 [docker/README.md](../../docker/README.md)
