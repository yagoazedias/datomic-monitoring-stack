FROM clojure:temurin-17-tools-deps AS deps

ARG JMX_EXPORTER_VERSION=1.0.1

WORKDIR /app

# Install JMX javaagent
RUN mkdir -p /opt/jmx_exporter && \
    curl -fsSL "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar" \
    -o /opt/jmx_exporter/jmx_prometheus_javaagent.jar

# Seed private Datomic jars into local Maven repo
COPY local-repo/ /root/.m2/repository/

# Resolve all deps (cached layer)
COPY deps.edn .
RUN clojure -P -A:test

FROM clojure:temurin-17-tools-deps

ARG JMX_EXPORTER_VERSION=1.0.1

WORKDIR /app

COPY --from=deps /root/.m2 /root/.m2
COPY --from=deps /opt/jmx_exporter /opt/jmx_exporter

COPY deps.edn .
COPY src src

EXPOSE 8080 9778

ENV DATOMIC_DB_URI="datomic:sql://monitoring?jdbc:postgresql://postgres:5432/datomic?user=datomic&password=datomic"
ENV KAFKA_BOOTSTRAP_SERVERS="kafka:29092"
ENV PORT="8080"

CMD ["clojure", \
     "-J-javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=9778:/opt/jmx_exporter/config.yml", \
     "-M", "-m", "peer.core"]
