ARG KAFKA_VERSION=4.3.1
ARG JMX_EXPORTER_VERSION=1.6.0

FROM alpine:3.22 AS jmx-exporter
ARG JMX_EXPORTER_VERSION
RUN wget -q -O /jmx_prometheus_javaagent.jar \
    "https://github.com/prometheus/jmx_exporter/releases/download/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"

FROM apache/kafka:${KAFKA_VERSION}
USER root
RUN mkdir -p /opt/kafka/jmx-exporter
COPY --from=jmx-exporter /jmx_prometheus_javaagent.jar /opt/kafka/jmx-exporter/jmx_prometheus_javaagent.jar
COPY infra/kafka/jmx-exporter.yaml /opt/kafka/jmx-exporter/config.yaml
RUN chmod 0444 /opt/kafka/jmx-exporter/*
USER appuser
