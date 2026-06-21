FROM eclipse-temurin:17-jre

ARG DATOMIC_VERSION=1.0.6711
ARG JMX_EXPORTER_VERSION=1.0.1

RUN apt-get update && apt-get install -y --no-install-recommends \
    netcat-openbsd unzip curl && \
    rm -rf /var/lib/apt/lists/*

# Install JMX Prometheus javaagent
RUN mkdir -p /opt/jmx_exporter && \
    curl -fsSL "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
    -o /opt/jmx_exporter/jmx_prometheus_javaagent.jar

WORKDIR /opt/datomic

COPY datomic-pro-${DATOMIC_VERSION}.zip /tmp/
RUN unzip /tmp/datomic-pro-${DATOMIC_VERSION}.zip -d /tmp/ && \
    cp -r /tmp/datomic-pro-${DATOMIC_VERSION}/. /opt/datomic/ && \
    rm -rf /tmp/datomic-pro-${DATOMIC_VERSION} /tmp/datomic-pro-${DATOMIC_VERSION}.zip

COPY transactor.properties config/
COPY jmx-exporter-config.yml /opt/jmx_exporter/config.yml

RUN mkdir -p data log

EXPOSE 4334 4335 9779

CMD ["bin/transactor", "config/transactor.properties"]
