# GKE 生产镜像示例：在 Flink 2.3.1 基础上加入 Kafka SQL 连接器、Prometheus Reporter、GCS 文件系统插件与实验 Jar
# 构建命令（在仓库根目录执行）：
#   docker build -f 14-deployment/gke/Dockerfile -t REGION-docker.pkg.dev/PROJECT_ID/flink/flink-labs:2.3.1 .
FROM flink:2.3.1-scala_2.12-java17

ARG FLINK_VERSION=2.3.1
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.3

# Kafka SQL 连接器
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar /opt/flink/lib/

# Prometheus Metrics Reporter
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-metrics-prometheus/${FLINK_VERSION}/flink-metrics-prometheus-${FLINK_VERSION}.jar /opt/flink/lib/

# GCS 文件系统插件（用于 gs:// 上的 Checkpoint / Savepoint / HA 元数据）
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-gs-fs-hadoop/${FLINK_VERSION}/flink-gs-fs-hadoop-${FLINK_VERSION}.jar /opt/flink/lib/

# 实验 Jar（先执行 cd java-labs && mvn -q clean package -DskipTests）
COPY java-labs/target/flink-labs-1.0.0.jar /opt/flink/usrlib/flink-labs-1.0.0.jar

USER root
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-*.jar \
        /opt/flink/lib/flink-metrics-prometheus-*.jar \
        /opt/flink/lib/flink-gs-fs-hadoop-*.jar \
    && chown flink:flink /opt/flink/usrlib/flink-labs-1.0.0.jar
USER flink
