# 本地实验专用 Flink 镜像：在官方 2.3.1 镜像基础上补充 Kafka SQL 连接器与 Prometheus 指标上报器
FROM flink:2.3.1-scala_2.12-java17

ARG FLINK_VERSION=2.3.1
ARG KAFKA_CONNECTOR_VERSION=5.1.0-2.3

# Kafka SQL 连接器（含 Kafka 客户端与 JSON/CSV/Avro 等常用 Format 依赖）
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/${KAFKA_CONNECTOR_VERSION}/flink-sql-connector-kafka-${KAFKA_CONNECTOR_VERSION}.jar /opt/flink/lib/

# Prometheus Metrics Reporter
ADD https://repo1.maven.org/maven2/org/apache/flink/flink-metrics-prometheus/${FLINK_VERSION}/flink-metrics-prometheus-${FLINK_VERSION}.jar /opt/flink/lib/

USER root
RUN chmod 644 /opt/flink/lib/flink-sql-connector-kafka-*.jar /opt/flink/lib/flink-metrics-prometheus-*.jar \
    && mkdir -p /opt/flink/usrlib /opt/flink/data /opt/flink/checkpoints /opt/flink/savepoints \
    && chown -R flink:flink /opt/flink/usrlib /opt/flink/data /opt/flink/checkpoints /opt/flink/savepoints
USER flink
