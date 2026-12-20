# 第 15 章 安全

> 所属阶段：阶段三 · 生产实战 ｜ 难度：⭐⭐ ｜ 前置章节：[第 10 章 连接器与数据集成](../10-connectors/README.md)、[第 14 章 部署与运维](../14-deployment/README.md)

## 学习目标

学完本章，你将能够：

- 说出 Flink 集群的主要攻击面（REST / Web UI、内部 RPC 与数据传输、Kafka、SQL 凭据、Kubernetes 权限）与纵深防御思路
- 检查本地集群的 Web UI / REST 暴露面，理解为什么生产环境必须做访问控制与 TLS
- 说出内部通信与 REST 的 SSL/TLS 关键配置键（`security.ssl.*`、`security.ssl.rest.*`）及 keystore / truststore 的作用
- 为 Kafka Source / Sink 配置 SASL/SSL 认证（`security.protocol`、`sasl.mechanism`、`sasl.jaas.config` 等）
- 了解 Hadoop 生态下 Kerberos 登录的关键配置（`security.kerberos.login.*`）
- 在 Flink SQL 与部署清单中避免明文密钥，使用 Secret Manager / 环境变量注入凭据
- 输出一份覆盖网络、认证、传输加密、凭据与审计的生产安全检查清单

## 本章导读

实时计算链路往往连接着最核心的数据：订单、支付、用户行为、风控规则。一旦 Flink 集群或凭据失守，攻击者不仅能读取数据，还能通过 REST API 取消作业、提交恶意 Jar。安全不是某个开关，而是**纵深防御**：网络隔离、入口认证、传输加密、外部系统认证、凭据管理与审计缺一不可。

本章以“概念 + 真实配置键 + 最小示例”的方式展开。**除本地检查类实验外，SSL / SASL / Kerberos / Secret Manager 示例均标注为配置示例，需在具备相应证书或认证组件的环境中验证，不要把它们当作已在本地实测的结论。**

```mermaid
flowchart LR
    User["用户 / 平台"] --> Proxy["Ingress / 认证代理<br/>TLS 终止"]
    Proxy --> REST["REST / Web UI<br/>认证 + TLS"]
    REST --> JM["JobManager"]
    JM <-->|"RPC / Blob / 数据<br/>SSL/TLS"| TM["TaskManager"]
    JM --> Kafka["Kafka<br/>SASL / SSL"]
    TM --> Kafka
    JM --> HDFS["HDFS / Hive<br/>Kerberos"]
    TM --> DB["数据库<br/>最小权限账号"]
    SM["Secret Manager"] --> K8sSecret["Kubernetes Secret /<br/>环境变量 / 挂载文件"]
    K8sSecret --> JM
    K8sSecret --> TM
```

## 核心概念

### 一、威胁模型与纵深防御

| 层面 | 典型风险 | 防护措施 |
| --- | --- | --- |
| 网络边界 | 8081 REST / Web UI 暴露公网，被未授权提交或取消作业 | 内网访问、Ingress + 认证代理 / IAP、NetworkPolicy、防火墙 |
| REST / Web UI | 默认无认证、HTTP 明文传输 | 收敛监听地址、启用认证与授权、TLS、限制来源 |
| 内部通信 | JM 与 TM 之间的 RPC、Blob、数据交换被窃听或篡改 | `security.ssl.enabled: true` + 统一证书与 truststore |
| 外部系统 | Kafka 未认证、HDFS 未启用 Kerberos | Kafka SASL/SSL、Kerberos、账号最小权限 |
| 凭据 | SQL 脚本、配置、镜像中出现明文密码 | Secret Manager + 注入 + 轮换；禁止提交到 Git |
| 平台权限 | Kubernetes ServiceAccount / GCP IAM 权限过大 | 最小 RBAC、Workload Identity、按作业隔离 |
| 审计与代码 | 无操作审计、日志打印敏感信息、恶意或有漏洞的 UDF / Jar | 审计日志、日志脱敏、代码审查、依赖扫描、固定版本 |

### 二、认证与授权

**现状认知**：Flink 默认的 REST API 与 Web UI **没有认证**，本地实验环境用浏览器或 `curl` 可直接访问 <http://localhost:8081>，也能直接调用 `/jobmanager/config`、取消作业等接口。这在本地学习没有问题，但生产环境绝不能把 8081 直接暴露到公网或办公网。

Flink 2.x 提供了 REST API 安全相关的扩展能力（例如 simple 认证与可插拔的 Authorizer；具体配置项名称与开启方式随版本演进，**请以官方安全文档与配置文档为准**）。生产实践中通常分两层配合：

| 层次 | 控制内容 | 常见实现 |
| --- | --- | --- |
| 平台级访问控制 | 谁能访问 Web UI / REST、提交或取消作业、触发 Savepoint | Ingress + TLS + 认证代理、企业 SSO / IAP、Kubernetes RBAC |
| 数据级权限 | 谁能读哪些 Kafka Topic、表、目录，能写哪些结果库 | Kafka ACL、数据库账号授权、对象存储 IAM、Catalog 权限 |
| 集群内部 | 哪些 Pod / 主机能连接 JM、TM 与指标端口 | NetworkPolicy、安全组、仅集群内 Service 暴露 |

**最小暴露面配置要点**：

- `rest.bind-address` / `rest.bind-port`：只绑定需要监听的地址与端口（本地实验为 `0.0.0.0` 方便容器端口映射；生产由 Ingress / Service 控制入口）；
- Web UI / REST 通过 Ingress、Service 或认证代理对外，**不直接暴露 NodePort / LoadBalancer 到公网**；
- Kubernetes 中使用独立命名空间、NetworkPolicy 与最小权限 ServiceAccount。

### 三、SSL/TLS：REST、RPC 与数据传输

Flink 使用 Java 密钥库（keystore）与信任库（truststore）管理证书：

- **keystore**：保存服务端自己的私钥与证书链，供对端校验；
- **truststore**：保存自己信任的 CA 证书，用于校验对端证书（双向认证时尤其重要）。

| 配置键 | 作用 |
| --- | --- |
| `security.ssl.enabled` | 内部通信（RPC、数据交换、Blob 等）SSL 总开关，默认关闭 |
| `security.ssl.keystore` / `security.ssl.keystore-password` / `security.ssl.key-password` | 内部通信服务端密钥库及口令 |
| `security.ssl.truststore` / `security.ssl.truststore-password` | 内部通信信任库及口令 |
| `security.ssl.rest.enabled` | 为 REST / Web UI 端点单独开启 SSL |
| `security.ssl.rest.keystore` / `security.ssl.rest.keystore-password` / `security.ssl.rest.key-password` | REST 端点密钥库及口令 |
| `security.ssl.rest.truststore` / `security.ssl.rest.truststore-password` | REST 端点信任库及口令 |

使用要点：

1. 开启 `security.ssl.enabled` 时，JobManager、TaskManager、客户端（提交作业的 CLI / SQL Client）需要**使用一致的证书与信任配置**，否则会出现连接失败；
2. 生产环境应使用企业 CA 或内部 CA 签发的证书，而不是自签证书；证书要包含正确的主机名 / SAN；
3. keystore 与 truststore 通过 Kubernetes Secret 挂载到容器，密码通过 Secret 注入，不写入镜像；
4. 上述键名以 Flink 2.3 配置文档为准，不同小版本的默认值与可选项可能有差异。

### 四、Kafka SASL / SSL

Flink 与 Kafka 之间的认证本质上是 **Kafka 客户端属性**。在 Flink SQL Kafka 连接器中加 `properties.` 前缀；在 DataStream 的 `KafkaSource` / `KafkaSink` 中通过 `setProperty` / `setProperties` 设置。

| Kafka 属性 | 说明 | 常见取值 |
| --- | --- | --- |
| `security.protocol` | 传输与认证协议 | `PLAINTEXT`、`SSL`、`SASL_PLAINTEXT`、`SASL_SSL` |
| `sasl.mechanism` | SASL 机制 | `PLAIN`、`SCRAM-SHA-256`、`SCRAM-SHA-512`、`GSSAPI` |
| `sasl.jaas.config` | JAAS 登录配置，包含账号密码或 keytab | 见下方示例 |
| `sasl.kerberos.service.name` | Kerberos 服务名 | 通常为 `kafka` |
| `ssl.truststore.location` / `ssl.truststore.password` | 校验 Broker 证书 | 挂载到容器的 truststore 路径与口令 |
| `ssl.keystore.location` / `ssl.keystore.password` / `ssl.key.password` | 双向 TLS 客户端证书 | 按需配置 |
| `ssl.endpoint.identification.algorithm` | 主机名校验（默认 `https`） | 不建议关闭，否则有中间人风险 |

JAAS 配置示例（注意末尾分号；SQL 中单引号字符串内部使用双引号）：

```text
# PLAIN（必须配合 SASL_SSL 或受信网络，避免密码明文传输）
org.apache.kafka.common.security.plain.PlainLoginModule required username="flink" password="<PASSWORD>";

# SCRAM
org.apache.kafka.common.security.scram.ScramLoginModule required username="flink" password="<PASSWORD>";
```

```mermaid
sequenceDiagram
    participant F as Flink Kafka Client
    participant K as Kafka Broker
    F->>K: TCP 连接 + TLS 握手
    K-->>F: 服务端证书
    F->>F: 用 truststore 校验证书与主机名
    F->>K: SASL 握手（PLAIN / SCRAM / GSSAPI）
    K-->>F: 认证挑战与结果
    F->>K: 认证通过后 Produce / Consume
```

> **提示**：本地实验 Kafka 使用 `PLAINTEXT` 且无认证，仅用于学习。SASL/SSL 配置示例需在具备相应认证的 Kafka 集群上验证。

### 五、Kerberos（Hadoop 生态）

当 HDFS、Hive、HBase 或 Kafka 启用 Kerberos 时，Flink 作业需要完成 Kerberos 登录。Flink 提供以下登录相关配置键：

| 配置键 | 说明 |
| --- | --- |
| `security.kerberos.login.keytab` | keytab 文件路径（高敏感凭据，通过 Secret 挂载） |
| `security.kerberos.login.principal` | 主体名，如 `flink@EXAMPLE.COM` |
| `security.kerberos.login.use-ticket-cache` | 是否使用本地票据缓存 |
| `security.kerberos.login.contexts` | 需要登录的上下文，如 `Client,Kafka` |

补充说明：

- JVM 需要能读取 `krb5.conf`（通过容器挂载 `/etc/krb5.conf`，或用 `env.java.opts.all` 指定 `-Djava.security.krb5.conf=...`）；
- keytab 文件权限应严格限制（仅运行用户可读），并纳入轮换计划；
- Kafka 使用 GSSAPI 时，还需配置 `sasl.mechanism=GSSAPI`、`sasl.kerberos.service.name=kafka` 以及指向 keytab 的 `sasl.jaas.config`；
- Flink 2.x 的 Kerberos 登录细节与限制以官方 Kerberos 文档为准。

### 六、SQL 安全与凭据管理

Flink SQL 本身**不提供面向多用户的细粒度权限控制**。生产中的 SQL 安全通常由三部分共同保障：

1. **平台层**：SQL Gateway / 自研平台统一做用户认证、作业归属、提交审批与权限校验；
2. **外部系统**：Kafka ACL、数据库账号权限、对象存储 IAM、Catalog 权限；
3. **凭据管理**：作业不持有明文密码，由 Secret Manager 注入并在提交时渲染。

| 做法 | 评价 |
| --- | --- |
| 把 `password="P@ssw0rd"` 直接写进 SQL 脚本或 `FlinkDeployment` | 禁止：明文进入 Git、镜像与 Web UI 配置 |
| 把密钥写入自定义 Docker 镜像 | 禁止：镜像可被拉取，且难以轮换 |
| 使用 `${KAFKA_PASSWORD}` 占位符，提交前由环境变量或 Secret 渲染 | 推荐：密钥不落盘、可轮换 |
| 通过 Secret Manager 挂载为文件，在 UDF / 连接器初始化时读取 | 推荐：适合证书、keytab 等文件型凭据 |
| 按作业分配独立账号，只授予所需 Topic / 表 / 前缀权限 | 推荐：最小权限、便于审计与吊销 |

```mermaid
flowchart LR
    A["GCP Secret Manager<br/>secret 版本"] --> B["External Secrets Operator /<br/>Secrets Store CSI Driver"]
    B --> C["Kubernetes Secret"]
    C --> D["Pod 环境变量 /<br/>挂载文件"]
    D --> E["作业配置 /<br/>SQL 模板渲染"]
    E --> F["Kafka / 数据库 / HDFS"]
```

GCP Secret Manager 最小示例（创建 Secret 与版本）：

```bash
gcloud secrets create kafka-password --replication-policy="automatic"
printf '%s' "$KAFKA_PASSWORD" | gcloud secrets versions add kafka-password --data-file=-
```

External Secrets Operator 同步为 Kubernetes Secret 的示例（CRD 版本以所用 ESO 版本为准）：

```yaml
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata: {name: flink-kafka-credentials, namespace: flink-prod}
spec:
  refreshInterval: 1h
  secretStoreRef: {name: gcp-secret-store, kind: ClusterSecretStore}
  target: {name: flink-kafka-credentials}
  data:
    - secretKey: KAFKA_PASSWORD
      remoteRef: {key: kafka-password}
```

### 七、网络隔离与最小权限

- **命名空间 / 子网隔离**：Flink 运行在独立命名空间与节点池，生产与测试环境分离；
- **NetworkPolicy**：默认拒绝，仅放行 JM/TM 之间、Flink 到 Kafka、对象存储、数据库的必要流量；
- **REST / UI 入口**：只经 Ingress 暴露，启用 TLS 与认证；运维通道走堡垒机或 VPN；
- **Kubernetes ServiceAccount**：Operator 与作业 Pod 使用独立 ServiceAccount，RBAC 按命名空间最小授权；
- **Workload Identity**：GKE 上用 KSA 绑定 GSA，按 Bucket / Secret 粒度授权（第 14 章）；
- **容器用户**：官方镜像默认以 `flink` 非 root 用户运行，不要随意改为 root；
- **依赖与 UDF**：自定义 Jar / UDF 以集群身份执行，能访问网络与文件系统，必须审查来源并扫描依赖。

### 八、审计与日志脱敏

- **审计事件**：作业提交 / 取消 / 重启、Savepoint 触发与恢复、配置变更、镜像升级、权限变更；
- **日志脱敏**：禁止打印密码、token、JAAS 配置、带凭据的连接串；注意 Flink 的配置可能通过 REST / Web UI 展示，敏感值不要以明文出现在配置中；
- **集中收集**：将 JM / TM 日志与审计日志接入 Cloud Logging 或集中日志平台，设置保留周期与访问控制；
- **异常告警**：REST 401 / 403 激增、非工作时间作业变更、来源 IP 异常等。

## 原理深入

### 1. TLS 握手与 keystore / truststore 的分工

```mermaid
sequenceDiagram
    participant C as Client
    participant S as Server
    C->>S: ClientHello（协议与套件）
    S->>C: ServerHello + 服务端证书
    C->>C: 用 truststore 校验证书链与主机名
    S->>C: 双向认证时请求并校验客户端证书
    C->>S: 密钥交换 / Finished
    S-->>C: 加密通道建立
```

- **keystore 是“我是谁”**：私钥与证书链，只有服务端（或双向认证中的客户端）持有；
- **truststore 是“我信谁”**：CA 证书，用来校验对端；
- Flink 内部通信（RPC、Blob、数据传输）与 REST 端点可以分别配置证书；开启全局 `security.ssl.enabled` 后，所有参与方都必须配置正确，否则会出现 `SSLHandshakeException` 或连接被拒绝；
- 证书过期是生产中最常见的“突然连不上”原因之一，需要纳入到期监控与轮换流程。

### 2. SASL 机制对比

| 机制 | 是否传输密码 | 是否需要 TLS | 特点 |
| --- | --- | --- | --- |
| `PLAIN` | 是（明文） | 强烈建议配合 `SASL_SSL` | 配置简单，适合内网受控环境 |
| `SCRAM-SHA-256/512` | 否（挑战-响应） | 建议配合 `SASL_SSL` | 密码不落线，broker 存储加盐哈希 |
| `GSSAPI`（Kerberos） | 否（票据） | 可选 | 适合已有 Kerberos 的企业环境，配置复杂 |

### 3. 凭据轮换与生效

1. 在 Secret Manager 创建新版本；
2. External Secrets Operator 按 `refreshInterval` 同步到 Kubernetes Secret（或 CSI 挂载更新文件）；
3. 以环境变量注入的凭据通常在 **Pod 重启** 后生效，需要滚动升级作业；
4. 以文件挂载的凭据可由应用或连接器重新读取，但需要确认组件是否支持热加载；
5. 轮换完成后吊销旧账号 / 旧密钥，并验证作业恢复消费与写入。

## 动手实验

> 实验 1 可在本地 Docker 环境直接完成；实验 2、3 为最小配置示例，用于理解配置键与验证方法，需在对应环境（本地单容器 / 具备 SASL 的 Kafka）中按实际版本验证。

### 实验 1：检查本地 Web UI / REST 的鉴权与暴露面

**目的**：建立“默认无认证”的直观认识，学会在部署前检查暴露面。

```bash
cd docker
docker compose up -d --build

# 1) 不带任何凭据访问 REST
curl -s http://localhost:8081/overview
curl -s -o /dev/null -w "HTTP %{http_code}\n" http://localhost:8081/jobmanager/config

# 2) 查看端口映射（8081 / 6123 绑定到宿主机）
docker compose ps

# 3) 在生效配置中查找 SSL 相关项（默认关闭）
curl -s http://localhost:8081/jobmanager/config | grep -i ssl
```

预期结果：`/overview` 直接返回集群 JSON，`/jobmanager/config` 返回 `HTTP 200`，说明**没有认证**；生效配置中 `security.ssl` 相关项为关闭状态或未配置；`docker compose ps` 显示 8081、6123 映射到宿主机。

**结论**：本地环境适合学习，但生产必须至少做到：不直接暴露 8081 / 6123、入口加 TLS 与认证、限制来源网络。

### 实验 2：为 REST 端点启用 TLS 的最小示例（本地可选）

**目的**：理解 keystore 与 REST SSL 配置键的对应关系。

> 说明：以下为最小示例配置，本课程未在生产环境验证；不同版本的键名或附加要求（如 truststore）可能不同，请以官方配置文档与启动日志为准。

```bash
cd docker
mkdir -p certs

# 生成自签 PKCS12 keystore（生产应使用 CA 签发证书）
keytool -genkeypair -alias flink-rest -keyalg RSA -keysize 2048 -validity 365 \
  -storetype PKCS12 -keystore certs/rest-keystore.p12 \
  -storepass changeit -keypass changeit \
  -dname "CN=localhost, OU=FlinkLabs, O=Course, L=Beijing, C=CN"

# 用已构建的本地镜像启动一个启用 REST SSL 的 JobManager（不修改 docker-compose.yml）
docker run --rm --name flink-rest-ssl -p 8443:8081 \
  -v "${PWD}/certs:/opt/flink/certs:ro" \
  -e FLINK_PROPERTIES="rest.bind-address: 0.0.0.0
rest.port: 8081
security.ssl.rest.enabled: true
security.ssl.rest.keystore: /opt/flink/certs/rest-keystore.p12
security.ssl.rest.keystore-password: changeit
security.ssl.rest.key-password: changeit" \
  flink-labs:2.3.1 jobmanager
```

另开一个终端验证（`-k` 仅用于本地自签证书测试）：

```bash
curl -k -s -o /dev/null -w "HTTPS %{http_code}\n" https://localhost:8443/overview
curl -s -o /dev/null -w "HTTP %{http_code}\n" http://localhost:8443/overview   # 明文访问 TLS 端口应失败
```

预期结果：HTTPS 返回 `HTTPS 200`；明文 HTTP 访问失败或返回非预期状态。验证完成后按 `Ctrl+C` 停止容器。

> 生产做法：证书由企业 CA 签发，keystore / truststore 以 Secret 挂载，口令通过 Secret 注入；同时评估是否开启全局 `security.ssl.enabled` 加密 JM 与 TM 之间的通信。

### 实验 3：Kafka SASL/SSL 配置最小示例（配置审阅）

**目的**：掌握 SQL 与 DataStream 两种写法，并学会自查凭据是否泄露。

> 本地实验 Kafka 为 `PLAINTEXT`，以下配置需在启用 SASL/SSL 的 Kafka 上验证。SQL 中的 `__KAFKA_PASSWORD__`、`__TRUSTSTORE_PASSWORD__` 是占位符，提交前由 Secret / 环境变量渲染，禁止提交真实密码。

**SQL 写法**：

```sql
CREATE TABLE kafka_secure (
    order_id BIGINT,
    user_id  STRING,
    amount   DECIMAL(10, 2),
    status   STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'broker-1:9093,broker-2:9093',
    'properties.group.id' = 'flink-secure-demo',
    'properties.security.protocol' = 'SASL_SSL',
    'properties.sasl.mechanism' = 'SCRAM-SHA-256',
    'properties.sasl.jaas.config' = 'org.apache.kafka.common.security.scram.ScramLoginModule required username="flink" password="__KAFKA_PASSWORD__";',
    'properties.ssl.truststore.location' = '/opt/flink/certs/kafka.truststore.p12',
    'properties.ssl.truststore.password' = '__TRUSTSTORE_PASSWORD__',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);
```

**DataStream 写法（KafkaSource 片段）**：

```java
Properties props = new Properties();
props.setProperty("security.protocol", "SASL_SSL");
props.setProperty("sasl.mechanism", "SCRAM-SHA-256");
props.setProperty("sasl.jaas.config", jaasConfig); // 从 Secret / 环境变量读取，不硬编码
props.setProperty("ssl.truststore.location", "/opt/flink/certs/kafka.truststore.p12");
props.setProperty("ssl.truststore.password", truststorePassword);

KafkaSource<String> source = KafkaSource.<String>builder()
        .setBootstrapServers("broker-1:9093").setTopics("orders").setGroupId("flink-secure-demo")
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setValueOnlyDeserializer(new SimpleStringSchema())
        .setProperties(props).build();
```

**自查清单**：

- [ ] `properties.` 前缀是否齐全（漏写会导致属性不生效）；JAAS 是否以分号结尾、账号密码是否来自 Secret；
- [ ] `truststore` 是否包含 Broker 证书的 CA，主机名与证书 SAN 是否匹配；Kafka 侧是否已创建用户并配置 ACL；
- [ ] 凭据是否出现在 Git、镜像、SQL 脚本、FlinkDeployment 中（应为“否”）。

## 最佳实践 / 进阶技巧

**生产安全检查清单**：

- [ ] 网络：REST / Web UI / 指标端口不直接暴露公网，NetworkPolicy 默认拒绝、按需放行；
- [ ] 入口：Ingress 或认证代理启用 TLS，接入企业 SSO / IAP；
- [ ] 认证授权：启用 Flink REST 安全能力或平台统一鉴权；Kubernetes RBAC 与 ServiceAccount 最小权限；
- [ ] 传输加密：内部通信与 REST 按需启用 SSL/TLS，证书由受信 CA 签发并有到期监控；
- [ ] 外部系统：Kafka 使用 SASL_SSL / Kerberos，HDFS 等启用 Kerberos，数据库账号最小权限；
- [ ] 凭据管理：Secret Manager 统一管理，禁止明文；按作业隔离账号；制定轮换计划；
- [ ] 镜像与代码：固定基础镜像版本、来源可信、镜像扫描、不使用 root 运行；SQL 无明文密钥，UDF / Jar 经审查与依赖扫描；
- [ ] 审计：作业变更、Savepoint、配置与权限变更可追溯；日志已脱敏并集中收集；
- [ ] 应急：凭据泄露时的吊销与轮换流程、REST 被未授权访问时的封禁与排查流程。

**进阶技巧**：

- 用 `kubectl auth can-i --list --as=system:serviceaccount:flink-prod:flink` 检查作业 ServiceAccount 权限；
- 将证书与 keytab 以只读 Secret 卷挂载，文件权限设为仅运行用户可读；
- 在 CI 中加入密钥扫描（如 gitleaks 类工具）与依赖漏洞扫描，阻断明文凭据入库；
- 为敏感 Topic 配置独立 Kafka 用户，按 Source / Sink 拆分读写 ACL；
- 使用最小权限的 GCP 角色，并把 Bucket 权限收窄到具体前缀。

## 常见坑与排查

| 现象 | 可能原因 | 定位与解决 |
| --- | --- | --- |
| Web UI 被外部访问甚至作业被取消 | 8081 / 6123 直接暴露且无认证 | 收敛网络与端口映射；入口加 TLS 与认证；检查 Ingress / Service 类型 |
| 开启 REST SSL 后 `curl` 报证书错误 | 使用自签证书未被信任 | 测试时用 `-k`；生产改用 CA 签发证书并配置正确 truststore |
| 开启 `security.ssl.enabled` 后 TM 连不上 JM | 各组件 keystore / truststore 或口令不一致，证书不含主机名 | 统一证书与配置；查看 JM / TM 日志中的 `SSLHandshakeException` |
| Kafka 报 `SaslAuthenticationException` | 用户名密码错误、mechanism 与 JAAS 类不匹配、用户未创建 | 核对 `sasl.mechanism` 与 JAAS 类；在 Broker 侧确认用户与 ACL |
| Kafka 报 SSL 握手失败或主机名校验失败 | truststore 缺 CA、证书 SAN 与 Broker 地址不匹配 | 修正 truststore 或证书；不要随意关闭 `ssl.endpoint.identification.algorithm` |
| SQL Kafka 连接器忽略安全属性 | 忘记加 `properties.` 前缀 | SQL 中 Kafka 客户端属性统一写成 `properties.<kafka-property>` |
| `sasl.jaas.config` 解析报错 | 缺少结尾分号、引号嵌套错误 | 整个值用单引号包裹，内部用双引号，末尾保留 `;` |
| SQL 脚本或配置中泄露密码 | 明文写入并提交到 Git / 镜像 / FlinkDeployment，或在 REST / Web UI 配置中可见 | 立即轮换密码；改用 Secret 引用或文件挂载；限制 REST 访问；清理历史与镜像层 |
| Kerberos 作业登录失败 | keytab 路径 / 权限 / principal 错误，`krb5.conf` 未挂载，`contexts` 缺失 | 检查 `security.kerberos.login.*`、文件权限与 JVM 参数；查看登录异常栈 |
| 作业权限过大 | 所有作业共用高权限 ServiceAccount / GSA | 按作业拆分账号与 RBAC；用 `kubectl auth can-i` 与 IAM 审计收敛 |

## 本章小结

- Flink 默认的 REST / Web UI **没有认证**，生产必须做网络收敛、入口认证与 TLS。
- 纵深防御覆盖：网络边界、入口认证授权、内部通信 SSL/TLS、外部系统认证、凭据管理、审计脱敏。
- 内部通信与 REST 的 TLS 通过 `security.ssl.*` 与 `security.ssl.rest.*` 配置，keystore 保存自身私钥证书，truststore 保存信任的 CA。
- Kafka 安全通过客户端属性配置：`security.protocol`、`sasl.mechanism`、`sasl.jaas.config`、`ssl.truststore.*` 等；SQL 中加 `properties.` 前缀。
- Kerberos 场景使用 `security.kerberos.login.*` 配置 keytab 与 principal，并确保 `krb5.conf` 可读。
- SQL 与部署清单中禁止明文密钥：使用 Secret Manager + External Secrets Operator / CSI 注入并定期轮换；每次上线前用安全检查清单逐项核对。

## 自测题

1. **选择题**：在 Flink SQL 的 Kafka 连接器中配置 SASL 认证，以下哪个属性写法是正确的？
   A. `'sasl.mechanism' = 'SCRAM-SHA-256'`
   B. `'properties.sasl.mechanism' = 'SCRAM-SHA-256'`
   C. `'kafka.sasl.mechanism' = 'SCRAM-SHA-256'`
   D. `'security.sasl.mechanism' = 'SCRAM-SHA-256'`
2. **选择题**：关于 keystore 与 truststore，下列说法正确的是？
   A. keystore 保存信任的 CA 证书，truststore 保存自己的私钥
   B. keystore 保存自己的私钥与证书链，truststore 保存信任的 CA 证书
   C. 两者都只保存用户名密码
   D. 开启 REST SSL 只需要 truststore
3. **简答题**：为什么说“把密码写进 Flink SQL 脚本”比写进环境变量更危险？请至少说出两点风险。
4. **简答题**：开启 `security.ssl.enabled: true` 后，TaskManager 无法连接 JobManager，你会优先检查哪些配置？
5. **操作题**：写出检查本地集群 REST 是否开启认证的两条命令，并说明生产环境应如何收敛 8081 端口的暴露面。
6. **设计题**：为“Flink on GKE 读取 SASL_SSL 认证的 Kafka 并写入 Cloud SQL”设计凭据管理方案。

<details>
<summary>参考答案</summary>

1. **B**。Flink SQL Kafka 连接器把 Kafka 客户端属性透传为 `properties.<key>`。
2. **B**。keystore 保存自身私钥与证书链，truststore 保存信任的 CA 证书；服务端只需 keystore 即可提供 TLS，双向认证时才需要校验客户端证书。
3. ① SQL 脚本通常纳入 Git 版本管理，明文密码会进入代码历史并可能被多人拉取；② 脚本可能被提交到集群、显示在 SQL Client 历史或 Web UI / REST 配置中，扩大泄露面；③ 密码轮换需要修改并重新发布脚本，容易遗留旧密码。使用环境变量 / Secret 注入可避免密码落盘并可独立轮换。
4. 检查 JM 与 TM 的 keystore / truststore 路径与口令是否一致、证书是否包含正确主机名 / SAN、truststore 是否信任 JM 证书；查看 JM 与 TM 日志中的 `SSLHandshakeException`；确认提交作业的客户端也配置了一致的信任库。
5. 命令：`curl -s http://localhost:8081/overview` 与 `curl -s -o /dev/null -w "%{http_code}\n" http://localhost:8081/jobmanager/config`，未认证直接返回 200 说明未开启认证。生产应收敛为仅集群内 Service 访问，通过 Ingress / 认证代理 / IAP 暴露并启用 TLS 与认证，同时用 NetworkPolicy 限制来源。
6. ① 在 GCP Secret Manager 保存 Kafka 账号密码与 truststore 口令，按 Secret 粒度授权给 GSA；② 通过 Workload Identity 让作业 KSA 绑定 GSA；③ 用 External Secrets Operator 或 Secrets Store CSI Driver 把 Secret 同步为 Kubernetes Secret 或挂载文件；④ 通过环境变量 / 文件注入 Pod，在提交时渲染到 Flink 配置或 SQL 模板；⑤ 数据库账号使用 Cloud SQL 最小权限用户并同样由 Secret 管理；⑥ 制定轮换周期：更新 Secret Manager 版本 → 同步 → 滚动升级作业 → 吊销旧凭据；⑦ 审计 Secret 访问与作业变更。

</details>

## 官方参考

- Flink 2.3 文档 · 安全：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/ops/security/>
- Flink 2.3 文档 · 配置（含 SSL / Kerberos 配置键）：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/config/>
- Flink 2.3 文档 · 部署概览：<https://nightlies.apache.org/flink/flink-docs-release-2.3/docs/deployment/overview/>
- Apache Kafka 文档 · Security：<https://kafka.apache.org/documentation/#security>
- Google Cloud · Secret Manager 文档：<https://cloud.google.com/secret-manager/docs>
- External Secrets Operator 文档：<https://external-secrets.io/>
