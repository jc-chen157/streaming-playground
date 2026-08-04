ARG MAVEN_VERSION=3.9.16
ARG FLINK_VERSION=2.2.1

FROM maven:${MAVEN_VERSION}-eclipse-temurin-17 AS build
WORKDIR /workspace
COPY contracts/ contracts/
COPY jobs/flink/order-analytics-java/pom.xml jobs/flink/order-analytics-java/pom.xml
RUN mvn -B -f jobs/flink/order-analytics-java/pom.xml dependency:go-offline
COPY jobs/flink/order-analytics-java/src/ jobs/flink/order-analytics-java/src/
RUN mvn -B -f jobs/flink/order-analytics-java/pom.xml -DskipTests package

FROM flink:${FLINK_VERSION}-java17
USER root
RUN mkdir -p /opt/flink/usrlib /opt/flink/checkpoints /opt/flink/savepoints \
    && chown -R flink:flink /opt/flink/usrlib /opt/flink/checkpoints /opt/flink/savepoints
COPY --from=build /workspace/jobs/flink/order-analytics-java/target/order-analytics.jar /opt/flink/usrlib/order-analytics.jar
USER flink
