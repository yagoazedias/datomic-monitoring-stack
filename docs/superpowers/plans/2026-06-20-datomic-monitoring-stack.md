# datomic-monitoring-stack Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Docker Compose stack with Datomic Pro (transactor + Clojure Pedestal peer), single-node Kafka (KRaft), and full observability via JMX → Prometheus → Grafana.

**Architecture:** PostgreSQL backs the Datomic transactor. A Clojure peer connects to Datomic (reads/writes) and Kafka (produces on write, consumes in background). JMX Prometheus javaagent is embedded in both the transactor and peer JVMs; Kafka uses a sidecar JMX exporter container. Three pre-provisioned Grafana dashboards cover transactor internals, peer cache, and Kafka broker metrics.

**Tech Stack:** Docker Compose v2, Datomic Pro 1.0.6711, Clojure 1.12.0, Pedestal 0.7.0, Kafka Confluent 7.6.0 (KRaft), JMX Prometheus Javaagent 1.0.1, `sscaling/jmx-prometheus-exporter` (Kafka sidecar), Prometheus, Grafana.

## Global Constraints

- Datomic Pro 1.0.6711: zip at `transactor/datomic-pro-1.0.6711.zip` (gitignored, downloaded from my.datomic.com)
- `peer/local-repo/` (gitignored): private Datomic jars extracted from the zip; must exist before `docker compose build`
- `DATOMIC_LICENSE_KEY` set in `.env` (gitignored, copied from `.env.example`)
- JMX Prometheus Javaagent version: 1.0.1 (pinned in Dockerfiles via `ARG JMX_EXPORTER_VERSION=1.0.1`)
- Kafka image: `confluentinc/cp-kafka:7.6.0`, KRaft mode, single node, topic `entities` created by an init container
- Datomic DB URI format: `datomic:sql://monitoring?jdbc:postgresql://postgres:5432/datomic?user=datomic&password=datomic`
- All services on Docker network `datomic-monitoring`
- Grafana credentials: `admin/admin`, port 3000; datasource UID: `prometheus`
- Peer REST API port: 8080; Transactor JMX port: 9779; Peer JMX port: 9778; Kafka JMX sidecar: 5556

---

## File Structure

```
datomic-monitoring-stack/
├── docker-compose.yml
├── .env.example
├── .gitignore
├── CLAUDE.md
├── scripts/
│   └── extract-peer-deps.sh          # Extracts private Datomic jars to peer/local-repo/
├── postgres/
│   └── init-datomic.sql              # Creates datomic_kvs table
├── transactor/
│   ├── Dockerfile                    # eclipse-temurin:17-jre + Datomic zip + jmx javaagent
│   ├── transactor.properties         # protocol=sql, host=transactor, port=4334
│   └── jmx-exporter-config.yml      # Captures datomic:* and java.lang:* MBeans
├── kafka/
│   └── jmx-exporter-config.yml      # Kafka broker JMX rules (sidecar exporter)
├── peer/
│   ├── Dockerfile                    # clojure:temurin-17-tools-deps + jmx javaagent, multi-stage
│   ├── deps.edn                      # Datomic peer, Pedestal, Kafka clients, Cheshire, PostgreSQL
│   ├── local-repo/                   # GITIGNORED: private Datomic jars (com/datomic/*)
│   ├── src/peer/
│   │   ├── core.clj                  # main: connect Datomic, start consumer, start Pedestal
│   │   ├── db.clj                    # schema def, write!, read-by-id
│   │   ├── messaging.clj             # make-producer, produce!, make-consumer, start-consumer!
│   │   └── routes.clj                # Pedestal route table, post-entity and get-entity interceptors
│   └── test/peer/
│       ├── db_test.clj               # TDD tests using datomic:mem://
│       └── routes_test.clj           # Pedestal test helpers + with-redefs for messaging
├── prometheus/
│   └── prometheus.yml                # Three scrape targets: transactor:9779, peer:9778, jmx-kafka:5556
└── grafana/
    ├── provisioning/
    │   ├── datasources/prometheus.yml
    │   └── dashboards/datomic.yml
    └── dashboards/
        ├── datomic-transactor.json   # JVM + Datomic transactor internal metrics
        ├── datomic-peer.json         # Peer JVM + Kafka consumer metrics
        └── kafka-broker.json         # Kafka broker I/O + JVM metrics
```

---

### Task 1: Repository scaffold + postgres service

**Files:**
- Create: `docker-compose.yml` (postgres service only)
- Create: `.env.example`
- Create: `.gitignore`
- Create: `CLAUDE.md`
- Create: `postgres/init-datomic.sql`
- Create: `scripts/extract-peer-deps.sh`

**Interfaces:**
- Produces: running postgres container reachable at `postgres:5432`, `datomic_kvs` table created

- [ ] **Step 1: Create .gitignore**

```
# Datomic distribution (licensed, must be downloaded manually)
transactor/datomic-pro-*.zip
peer/local-repo/

# Secrets
.env

# Docker volumes
data/

# Editor
.idea/
*.iml
```

- [ ] **Step 2: Create .env.example**

```
# Copy to .env and fill in values before running docker compose up.

# Datomic version — must match the zip in transactor/
DATOMIC_VERSION=1.0.6711

# Datomic Pro license key — https://my.datomic.com (My Account > Licenses)
DATOMIC_LICENSE_KEY=

# Resource limits
POSTGRES_CPUS=1
POSTGRES_MEM=1G
TRANSACTOR_CPUS=2
TRANSACTOR_MEM=4G
KAFKA_CPUS=2
KAFKA_MEM=2G
JMX_KAFKA_CPUS=0.5
JMX_KAFKA_MEM=256M
PEER_CPUS=1
PEER_MEM=2G
PROMETHEUS_CPUS=0.5
PROMETHEUS_MEM=512M
GRAFANA_CPUS=0.5
GRAFANA_MEM=256M

# JVM options
TRANSACTOR_JAVA_OPTS=-Xms1g -Xmx3g -XX:+UseG1GC
PEER_JAVA_OPTS=-Xms512m -Xmx1g
```

- [ ] **Step 3: Create postgres/init-datomic.sql**

```sql
CREATE TABLE IF NOT EXISTS datomic_kvs
(
  id  text    NOT NULL,
  rev integer,
  map text,
  val bytea,
  CONSTRAINT pk_id PRIMARY KEY (id)
);

ALTER TABLE datomic_kvs OWNER TO datomic;
```

- [ ] **Step 4: Create docker-compose.yml with postgres only**

```yaml
networks:
  datomic-monitoring:
    name: datomic-monitoring
    driver: bridge

services:
  postgres:
    image: postgres:16
    environment:
      POSTGRES_USER: datomic
      POSTGRES_PASSWORD: datomic
      POSTGRES_DB: datomic
    volumes:
      - ./postgres/init-datomic.sql:/docker-entrypoint-initdb.d/init-datomic.sql:ro
    deploy:
      resources:
        limits:
          cpus: '${POSTGRES_CPUS:-1}'
          memory: ${POSTGRES_MEM:-1G}
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U datomic"]
      interval: 5s
      timeout: 3s
      retries: 10
    networks:
      - datomic-monitoring
```

- [ ] **Step 5: Create scripts/extract-peer-deps.sh**

```bash
#!/usr/bin/env bash
set -e

ZIP="transactor/datomic-pro-1.0.6711.zip"
DEST="peer/local-repo"

if [ ! -f "$ZIP" ]; then
  echo "ERROR: $ZIP not found. Download datomic-pro-1.0.6711.zip from https://my.datomic.com and place it in transactor/"
  exit 1
fi

echo "Extracting private Datomic jars from $ZIP..."
TMPDIR=$(mktemp -d)
unzip -q "$ZIP" -d "$TMPDIR"
DATOMIC="$TMPDIR/datomic-pro-1.0.6711"

install_jar() {
  local group_path=$1
  local artifact=$2
  local version=$3
  local src_dir=$4
  local dest="$DEST/$group_path/$artifact/$version"
  mkdir -p "$dest"
  cp "$src_dir/$artifact-$version.jar" "$dest/" 2>/dev/null || true
  # Generate minimal POM if not present
  if [ ! -f "$dest/$artifact-$version.pom" ]; then
    cat > "$dest/$artifact-$version.pom" <<EOF
<project>
  <modelVersion>4.0.0</modelVersion>
  <groupId>${group_path//\//.}</groupId>
  <artifactId>$artifact</artifactId>
  <version>$version</version>
</project>
EOF
  fi
}

# Main datomic-pro jar
mkdir -p "$DEST/com/datomic/datomic-pro/1.0.6711"
cp "$DATOMIC/datomic-pro-1.0.6711.jar" "$DEST/com/datomic/datomic-pro/1.0.6711/"
cp "$DATOMIC/pom.xml" "$DEST/com/datomic/datomic-pro/1.0.6711/datomic-pro-1.0.6711.pom" 2>/dev/null || \
  cat > "$DEST/com/datomic/datomic-pro/1.0.6711/datomic-pro-1.0.6711.pom" <<EOF
<project><modelVersion>4.0.0</modelVersion><groupId>com.datomic</groupId><artifactId>datomic-pro</artifactId><version>1.0.6711</version></project>
EOF

# Private transitive deps from lib/
for jar_path in "$DATOMIC"/lib/datomic-lucene-core-*.jar \
                "$DATOMIC"/lib/memcache-asg-java-client-*.jar \
                "$DATOMIC"/lib/query-stats-*.jar \
                "$DATOMIC"/lib/query-support-*.jar; do
  [ -f "$jar_path" ] || continue
  filename=$(basename "$jar_path")
  artifact="${filename%-*}"
  version="${filename#${artifact}-}"
  version="${version%.jar}"
  dest_dir="$DEST/com/datomic/$artifact/$version"
  mkdir -p "$dest_dir"
  cp "$jar_path" "$dest_dir/"
  cat > "$dest_dir/$artifact-$version.pom" <<EOF
<project><modelVersion>4.0.0</modelVersion><groupId>com.datomic</groupId><artifactId>$artifact</artifactId><version>$version</version></project>
EOF
done

rm -rf "$TMPDIR"
echo "Done. Private jars installed to $DEST/"
```

```bash
chmod +x scripts/extract-peer-deps.sh
```

- [ ] **Step 6: Create CLAUDE.md**

```markdown
# CLAUDE.md

## Rules

**Any modification to the project must update CHANGELOG.md.**

## Prerequisites

1. Obtain `datomic-pro-1.0.6711.zip` from [my.datomic.com](https://my.datomic.com) and place it in `transactor/`
2. Run `./scripts/extract-peer-deps.sh` to populate `peer/local-repo/` with private Datomic jars
3. Copy `.env.example` to `.env` and fill in `DATOMIC_LICENSE_KEY`

## Running the stack

```bash
docker compose up --build -d
docker compose logs -f peer       # watch peer API
docker compose down
```

## Testing the peer locally

```bash
cd peer
clojure -M:test -m cognitect.test-runner -d test
```

## Architecture

```
postgres → transactor (JMX :9779) → peer (Pedestal :8080, JMX :9778)
kafka (JMX :9991) → jmx-kafka (:5556) → prometheus (:9090) → grafana (:3000)
```

## Ports

| Service | Port |
|---|---|
| Peer REST API | 8080 |
| Kafka | 9092 |
| Prometheus | 9090 |
| Grafana | 3000 (admin/admin) |
| Transactor JMX metrics | 9779 |
| Peer JMX metrics | 9778 |
| Kafka JMX metrics | 5556 |
```

- [ ] **Step 7: Verify postgres starts**

```bash
cp .env.example .env
docker compose up postgres -d
docker compose ps
# Expected: postgres healthy
docker compose exec postgres pg_isready -U datomic
# Expected: /var/run/postgresql:5432 - accepting connections
docker compose down
```

- [ ] **Step 8: Commit**

```bash
git add docker-compose.yml .env.example .gitignore CLAUDE.md postgres/ scripts/
git commit -m "feat: repository scaffold with postgres service"
```

---

### Task 2: Transactor service with JMX javaagent

**Files:**
- Create: `transactor/Dockerfile`
- Create: `transactor/transactor.properties`
- Create: `transactor/jmx-exporter-config.yml`
- Modify: `docker-compose.yml` — add `transactor` service

**Interfaces:**
- Consumes: postgres healthcheck (service_healthy)
- Produces: Datomic transactor listening on `transactor:4334`; JMX metrics endpoint at `transactor:9779/metrics`

- [ ] **Step 1: Create transactor/transactor.properties**

```properties
protocol=sql
host=transactor
port=4334
alt-host=transactor

memory-index-threshold=32m
memory-index-max=512m
object-cache-max=1g

data-dir=/opt/datomic/data
log-dir=/opt/datomic/log

sql-driver-class=org.postgresql.Driver
sql-url=jdbc:postgresql://postgres:5432/datomic
sql-user=datomic
sql-password=datomic

license-key=
```

- [ ] **Step 2: Create transactor/jmx-exporter-config.yml**

```yaml
startDelaySeconds: 0
lowercaseOutputName: true
lowercaseOutputLabelNames: true

# Capture all Datomic MBeans (domain varies by version; wildcard catches all)
# and standard JVM metrics
whitelistObjectNames:
  - "datomic*:*"
  - "java.lang:type=Memory"
  - "java.lang:type=GarbageCollector,*"
  - "java.lang:type=Threading"
  - "java.lang:type=OperatingSystem"

rules:
  # JVM Memory
  - pattern: 'java.lang<type=Memory><HeapMemoryUsage>(\w+)'
    name: jvm_heap_memory_$1_bytes
    labels:
      service: datomic-transactor

  - pattern: 'java.lang<type=GarbageCollector, name=(.+)><>CollectionTime'
    name: jvm_gc_collection_time_ms
    labels:
      gc: $1
      service: datomic-transactor

  - pattern: 'java.lang<type=GarbageCollector, name=(.+)><>CollectionCount'
    name: jvm_gc_collection_count
    labels:
      gc: $1
      service: datomic-transactor

  - pattern: 'java.lang<type=Threading><>(\w+ThreadCount)'
    name: jvm_threads_$1
    labels:
      service: datomic-transactor
    attrNameSnakeCase: true

  # Datomic metrics — wildcard captures all attributes from all Datomic MBeans
  - pattern: 'datomic.*<.*><>(\w+)'
    name: datomic_transactor_$1
    labels:
      service: datomic-transactor
    attrNameSnakeCase: true
```

- [ ] **Step 3: Create transactor/Dockerfile**

```dockerfile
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
```

- [ ] **Step 4: Add transactor service to docker-compose.yml**

Add after the `postgres` service block:

```yaml
  transactor:
    build:
      context: ./transactor
      args:
        DATOMIC_VERSION: ${DATOMIC_VERSION:-1.0.6711}
    environment:
      DATOMIC_LICENSE_KEY: ${DATOMIC_LICENSE_KEY}
    command:
      - bash
      - -c
      - >-
        grep -v '^license-key=' config/transactor.properties > /tmp/transactor.properties &&
        echo "license-key=${DATOMIC_LICENSE_KEY}" >> /tmp/transactor.properties &&
        exec bin/transactor
        -javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=9779:/opt/jmx_exporter/config.yml
        ${TRANSACTOR_JAVA_OPTS:--Xms1g -Xmx3g -XX:+UseG1GC}
        /tmp/transactor.properties
    deploy:
      resources:
        limits:
          cpus: '${TRANSACTOR_CPUS:-2}'
          memory: ${TRANSACTOR_MEM:-4G}
    depends_on:
      postgres:
        condition: service_healthy
    healthcheck:
      test: ["CMD-SHELL", "nc -z $$(hostname -I | awk '{print $$1}') 4334"]
      interval: 10s
      timeout: 5s
      retries: 30
      start_period: 60s
    networks:
      - datomic-monitoring
```

- [ ] **Step 5: Build and verify transactor starts**

```bash
docker compose up postgres transactor -d --build
# Wait ~60s for transactor to initialize
docker compose logs transactor | tail -20
# Expected: lines containing "System started datomic:sql://..."
```

- [ ] **Step 6: Verify JMX metrics endpoint**

```bash
curl -s http://localhost:9779/metrics | head -30
# Expected: lines starting with # HELP and metric values
# Look for lines containing "jvm_heap" and "datomic"
```

- [ ] **Step 7: Commit**

```bash
docker compose down
git add transactor/ docker-compose.yml
git commit -m "feat: add transactor service with JMX prometheus javaagent"
```

---

### Task 3: Kafka service + JMX sidecar + topic init

**Files:**
- Create: `kafka/jmx-exporter-config.yml`
- Modify: `docker-compose.yml` — add `kafka`, `jmx-kafka`, `kafka-init` services

**Interfaces:**
- Produces: Kafka broker at `kafka:29092` (internal), `localhost:9092` (external); topic `entities` exists; JMX metrics at `jmx-kafka:5556/metrics`

- [ ] **Step 1: Create kafka/jmx-exporter-config.yml**

```yaml
hostPort: kafka:9991
lowercaseOutputName: true
lowercaseOutputLabelNames: true

whitelistObjectNames:
  - java.lang:*
  - kafka.server:type=BrokerTopicMetrics,*
  - kafka.server:type=ReplicaManager,*
  - kafka.server:type=KafkaRequestHandlerPool,*
  - kafka.network:type=RequestMetrics,*
  - kafka.coordinator.group:*
  - kafka.log:*
  - kafka.controller:*

blacklistObjectNames:
  - java.lang:type=ClassLoading,*
  - java.lang:type=Compilation,*

rules:
  # JVM Memory
  - pattern: 'java.lang<type=Memory><HeapMemoryUsage>(\w+)'
    name: kafka_jvm_heap_$1_bytes
    labels:
      service: kafka-broker

  - pattern: 'java.lang<type=GarbageCollector, name=(.+)><>CollectionTime'
    name: kafka_jvm_gc_time_ms
    labels:
      gc: $1
      service: kafka-broker

  # Broker throughput
  - pattern: 'kafka.server<type=BrokerTopicMetrics, name=(BytesInPerSec|BytesOutPerSec|MessagesInPerSec)><>(OneMinute)Rate'
    name: kafka_server_broker_topic_metrics_$1_rate
    labels:
      aggregate: $2
      service: kafka-broker

  - pattern: 'kafka.server<type=BrokerTopicMetrics, name=(BytesInPerSec|BytesOutPerSec|MessagesInPerSec), topic=([^,]+)><>(OneMinute)Rate'
    name: kafka_server_broker_topic_metrics_$1_rate
    labels:
      topic: $2
      aggregate: $3
      service: kafka-broker

  # Consumer group coordinator
  - pattern: 'kafka.coordinator.group<type=GroupMetadataManager, name=([^,]+)><>(Value)'
    name: kafka_coordinator_group_$1
    labels:
      service: kafka-broker

  # Log size
  - pattern: 'kafka.log<type=Log, name=Size, topic=([^,]+), partition=([^,]+)><>Value'
    name: kafka_log_size_bytes
    labels:
      topic: $1
      partition: $2
      service: kafka-broker

  # Controller
  - pattern: 'kafka.controller<type=KafkaController, name=([^,]+)><>Value'
    name: kafka_controller_$1
    labels:
      service: kafka-broker

  # Request handler
  - pattern: 'kafka.server<type=KafkaRequestHandlerPool, name=RequestHandlerAvgIdlePercent><>(\w+)'
    name: kafka_server_request_handler_idle_percent
    labels:
      aggregate: $1
      service: kafka-broker

  # Thread count
  - pattern: 'java.lang<type=Threading><>(\w+ThreadCount)'
    name: kafka_jvm_thread_$1
    labels:
      service: kafka-broker
    attrNameSnakeCase: true
```

- [ ] **Step 2: Add kafka, jmx-kafka, and kafka-init services to docker-compose.yml**

Add after the `transactor` service block:

```yaml
  kafka:
    image: confluentinc/cp-kafka:7.6.0
    environment:
      KAFKA_NODE_ID: 1
      CLUSTER_ID: 'datomic-monitoring-stack-v1'
      KAFKA_PROCESS_ROLES: broker,controller
      KAFKA_CONTROLLER_QUORUM_VOTERS: '1@kafka:29093'
      KAFKA_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://0.0.0.0:9092,CONTROLLER://kafka:29093
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR: 1
      KAFKA_TRANSACTION_STATE_LOG_MIN_ISR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: 'false'
      KAFKA_JMX_PORT: 9991
      KAFKA_JMX_HOSTNAME: kafka
      KAFKA_HEAP_OPTS: '-Xms512m -Xmx1g'
    deploy:
      resources:
        limits:
          cpus: '${KAFKA_CPUS:-2}'
          memory: ${KAFKA_MEM:-2G}
    healthcheck:
      test: ["CMD-SHELL", "kafka-topics --bootstrap-server localhost:9092 --list"]
      interval: 10s
      timeout: 5s
      retries: 20
      start_period: 30s
    ports:
      - "9092:9092"
    networks:
      - datomic-monitoring

  kafka-init:
    image: confluentinc/cp-kafka:7.6.0
    depends_on:
      kafka:
        condition: service_healthy
    command: >
      kafka-topics --bootstrap-server kafka:29092
        --create --if-not-exists
        --topic entities
        --partitions 1
        --replication-factor 1
    networks:
      - datomic-monitoring

  jmx-kafka:
    image: sscaling/jmx-prometheus-exporter
    environment:
      CONFIG_YML: /etc/jmx_exporter/config.yml
      JVM_OPTS: '-Xms64m -Xmx128m'
    volumes:
      - ./kafka/jmx-exporter-config.yml:/etc/jmx_exporter/config.yml:ro
    deploy:
      resources:
        limits:
          cpus: '${JMX_KAFKA_CPUS:-0.5}'
          memory: ${JMX_KAFKA_MEM:-256M}
    depends_on:
      kafka:
        condition: service_healthy
    ports:
      - "5556:5556"
    networks:
      - datomic-monitoring
```

- [ ] **Step 3: Build and verify Kafka starts**

```bash
docker compose up kafka kafka-init jmx-kafka -d
docker compose logs kafka-init
# Expected: "Created topic entities."
```

- [ ] **Step 4: Verify JMX sidecar metrics**

```bash
curl -s http://localhost:5556/metrics | grep kafka_server_broker
# Expected: several kafka_server_broker_topic_metrics_* lines
```

- [ ] **Step 5: Commit**

```bash
docker compose down
git add kafka/ docker-compose.yml
git commit -m "feat: add Kafka KRaft service with JMX sidecar and entities topic"
```

---

### Task 4: Peer – Datomic layer (TDD)

**Files:**
- Create: `peer/deps.edn`
- Create: `peer/src/peer/db.clj`
- Create: `peer/test/peer/db_test.clj`

**Interfaces:**
- Consumes: nothing external (uses `datomic:mem://` in tests)
- Produces:
  - `(peer.db/ensure-schema! conn)` — transacts schema, returns tx result
  - `(peer.db/write! conn value)` — returns `{:id uuid, :value string}`
  - `(peer.db/read-by-id db id-str)` — returns `{:id string, :value string}` or `nil`

- [ ] **Step 1: Run extract-peer-deps.sh to prepare local-repo**

```bash
./scripts/extract-peer-deps.sh
# Expected: "Done. Private jars installed to peer/local-repo/"
ls peer/local-repo/com/datomic/
# Expected: datomic-pro  datomic-lucene-core  memcache-asg-java-client  query-stats  query-support
```

- [ ] **Step 2: Create peer/deps.edn**

```clojure
{:paths ["src"]
 :deps {org.clojure/clojure            {:mvn/version "1.12.0"}
        com.datomic/datomic-pro        {:mvn/version "1.0.6711"}
        org.postgresql/postgresql      {:mvn/version "42.5.1"}
        io.pedestal/pedestal.service   {:mvn/version "0.7.0"}
        io.pedestal/pedestal.jetty     {:mvn/version "0.7.0"}
        org.apache.kafka/kafka-clients {:mvn/version "3.7.0"}
        cheshire/cheshire              {:mvn/version "5.13.0"}
        org.slf4j/slf4j-simple         {:mvn/version "2.0.13"}}
 :mvn/repos {"local" {:url "file:local-repo"}}
 :aliases {:test {:extra-paths ["test"]
                  :extra-deps  {io.github.cognitect-labs/test-runner
                                {:git/tag "v0.5.1" :git/sha "dfb30dd"}}}}}
```

- [ ] **Step 3: Write failing tests in peer/test/peer/db_test.clj**

```clojure
(ns peer.db-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [datomic.api :as d]
            [peer.db :as db]))

(def ^:private test-uri "datomic:mem://peer-db-test")

(defn- db-fixture [f]
  (d/create-database test-uri)
  (let [conn (d/connect test-uri)]
    (db/ensure-schema! conn)
    (f))
  (d/delete-database test-uri))

(use-fixtures :each db-fixture)

(deftest write-returns-id-and-value
  (testing "write! persists entity and returns generated UUID and original value"
    (let [conn (d/connect test-uri)
          result (db/write! conn "hello")]
      (is (uuid? (:id result)))
      (is (= "hello" (:value result))))))

(deftest read-by-id-returns-entity
  (testing "read-by-id retrieves a previously written entity"
    (let [conn (d/connect test-uri)
          {:keys [id]} (db/write! conn "world")
          found (db/read-by-id (d/db conn) (str id))]
      (is (= "world" (:value found)))
      (is (= (str id) (:id found))))))

(deftest read-by-id-returns-nil-for-unknown
  (testing "read-by-id returns nil when entity does not exist"
    (let [conn (d/connect test-uri)
          result (db/read-by-id (d/db conn) (str (java.util.UUID/randomUUID)))]
      (is (nil? result)))))
```

- [ ] **Step 4: Run tests to confirm they fail**

```bash
cd peer
clojure -M:test -m cognitect.test-runner -d test
# Expected: compilation error or "peer.db not found"
cd ..
```

- [ ] **Step 5: Create peer/src/peer/db.clj**

```clojure
(ns peer.db
  (:require [datomic.api :as d]))

(def ^:private schema
  [{:db/ident       :entity/id
    :db/valueType   :db.type/uuid
    :db/cardinality :db.cardinality/one
    :db/unique      :db.unique/identity}
   {:db/ident       :entity/value
    :db/valueType   :db.type/string
    :db/cardinality :db.cardinality/one}])

(defn ensure-schema! [conn]
  @(d/transact conn schema))

(defn write! [conn value]
  (let [id (java.util.UUID/randomUUID)]
    @(d/transact conn [{:entity/id    id
                        :entity/value value}])
    {:id id :value value}))

(defn read-by-id [db id-str]
  (let [uuid (java.util.UUID/fromString id-str)
        result (d/q '[:find ?v
                      :in $ ?id
                      :where [?e :entity/id ?id]
                             [?e :entity/value ?v]]
                    db uuid)]
    (when (seq result)
      {:id id-str :value (ffirst result)})))
```

- [ ] **Step 6: Run tests and confirm they pass**

```bash
cd peer
clojure -M:test -m cognitect.test-runner -d test
# Expected:
# Running tests in #{"test"}
# ...
# 3 tests, 4 assertions, 0 failures, 0 errors.
cd ..
```

- [ ] **Step 7: Commit**

```bash
git add peer/deps.edn peer/src/peer/db.clj peer/test/peer/db_test.clj peer/local-repo/.gitkeep
git commit -m "feat: peer Datomic layer with write! and read-by-id"
```

> Note: `peer/local-repo/` is gitignored. Add a `.gitkeep` inside so the directory is tracked as empty: `touch peer/local-repo/.gitkeep`

---

### Task 5: Peer – Kafka messaging layer

**Files:**
- Create: `peer/src/peer/messaging.clj`

**Interfaces:**
- Produces:
  - `(peer.messaging/make-producer bootstrap-servers)` → `KafkaProducer`
  - `(peer.messaging/produce! producer topic key value-map)` → `Future` (Kafka send)
  - `(peer.messaging/make-consumer bootstrap-servers group-id)` → `KafkaConsumer`
  - `(peer.messaging/start-consumer! consumer topics handler-fn)` → `Future` (background thread)
  - `(peer.messaging/stop-consumer! consumer)` → nil (wakes up and stops the consumer)

- [ ] **Step 1: Create peer/src/peer/messaging.clj**

```clojure
(ns peer.messaging
  (:require [cheshire.core :as json])
  (:import [org.apache.kafka.clients.producer KafkaProducer ProducerRecord]
           [org.apache.kafka.clients.consumer KafkaConsumer]
           [org.apache.kafka.common.errors WakeupException]
           [java.util Properties Collections]
           [java.time Duration]))

(defn make-producer [bootstrap-servers]
  (KafkaProducer.
    (doto (Properties.)
      (.put "bootstrap.servers" bootstrap-servers)
      (.put "key.serializer"   "org.apache.kafka.common.serialization.StringSerializer")
      (.put "value.serializer" "org.apache.kafka.common.serialization.StringSerializer")
      (.put "acks"             "1"))))

(defn produce! [^KafkaProducer producer topic key value-map]
  (.send producer (ProducerRecord. topic key (json/generate-string value-map))))

(defn make-consumer [bootstrap-servers group-id]
  (KafkaConsumer.
    (doto (Properties.)
      (.put "bootstrap.servers"  bootstrap-servers)
      (.put "group.id"           group-id)
      (.put "key.deserializer"   "org.apache.kafka.common.serialization.StringDeserializer")
      (.put "value.deserializer" "org.apache.kafka.common.serialization.StringDeserializer")
      (.put "auto.offset.reset"  "earliest"))))

(defn start-consumer! [^KafkaConsumer consumer topics handler-fn]
  (.subscribe consumer (Collections/unmodifiableList topics))
  (future
    (try
      (loop []
        (let [records (.poll consumer (Duration/ofMillis 1000))]
          (doseq [record records]
            (handler-fn (.key record)
                        (json/parse-string (.value record) true))))
        (recur))
      (catch WakeupException _
        nil)
      (catch Exception e
        (println "Consumer error:" (.getMessage e))))))

(defn stop-consumer! [^KafkaConsumer consumer]
  (.wakeup consumer))
```

- [ ] **Step 2: Verify compilation**

```bash
cd peer
clojure -M -e "(require 'peer.messaging) (println :ok)"
# Expected: :ok
cd ..
```

- [ ] **Step 3: Commit**

```bash
git add peer/src/peer/messaging.clj
git commit -m "feat: peer Kafka messaging layer (producer + consumer)"
```

---

### Task 6: Peer – REST API, core, and Dockerfile

**Files:**
- Create: `peer/src/peer/routes.clj`
- Create: `peer/src/peer/core.clj`
- Create: `peer/test/peer/routes_test.clj`
- Create: `peer/Dockerfile`
- Modify: `docker-compose.yml` — add `peer` service

**Interfaces:**
- Consumes: `peer.db/write!`, `peer.db/read-by-id`, `peer.messaging/produce!`
- Produces: HTTP server on :8080; `POST /entities` → 201 `{:id uuid, :value string}`; `GET /entities/:id` → 200 `{:id string, :value string}` or 404; `GET /health` → 200

- [ ] **Step 1: Write failing route tests in peer/test/peer/routes_test.clj**

```clojure
(ns peer.routes-test
  (:require [clojure.test :refer [deftest is testing use-fixtures]]
            [io.pedestal.test :refer [response-for]]
            [io.pedestal.http :as http]
            [cheshire.core :as json]
            [datomic.api :as d]
            [peer.db :as db]
            [peer.routes :as routes]))

(def ^:private test-uri "datomic:mem://routes-test")

(defn- test-service [conn]
  (-> {::http/routes (routes/build conn (constantly nil))
       ::http/type   :test}
      http/create-server))

(defn- db-fixture [f]
  (d/create-database test-uri)
  (let [conn (d/connect test-uri)]
    (db/ensure-schema! conn)
    (f conn))
  (d/delete-database test-uri))

(deftest post-entity-creates-and-returns-entity
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :post "/entities"
                                   :headers {"Content-Type" "application/json"}
                                   :body (json/generate-string {:value "test-value"}))]
        (is (= 201 (:status response)))
        (let [body (json/parse-string (:body response) true)]
          (is (string? (:id body)))
          (is (= "test-value" (:value body))))))))

(deftest get-entity-returns-existing-entity
  (db-fixture
    (fn [conn]
      (let [{:keys [id]} (db/write! conn "fetch-me")
            svc          (test-service conn)
            response     (response-for svc :get (str "/entities/" id))]
        (is (= 200 (:status response)))
        (let [body (json/parse-string (:body response) true)]
          (is (= (str id) (:id body)))
          (is (= "fetch-me" (:value body))))))))

(deftest get-entity-returns-404-for-unknown
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :get
                                   (str "/entities/" (java.util.UUID/randomUUID)))]
        (is (= 404 (:status response)))))))

(deftest health-check-returns-200
  (db-fixture
    (fn [conn]
      (let [svc      (test-service conn)
            response (response-for svc :get "/health")]
        (is (= 200 (:status response)))))))
```

- [ ] **Step 2: Run tests to confirm they fail**

```bash
cd peer
clojure -M:test -m cognitect.test-runner -d test
# Expected: compilation error "peer.routes not found"
cd ..
```

- [ ] **Step 3: Create peer/src/peer/routes.clj**

```clojure
(ns peer.routes
  (:require [io.pedestal.http :as http]
            [io.pedestal.http.route :as route]
            [io.pedestal.http.body-params :as body-params]
            [cheshire.core :as json]
            [datomic.api :as d]
            [peer.db :as db]
            [peer.messaging :as messaging]))

(defn- json-response [status body-map]
  {:status  status
   :headers {"Content-Type" "application/json"}
   :body    (json/generate-string body-map)})

(defn- post-entity-interceptor [conn producer]
  {:name  ::post-entity
   :enter (fn [{:keys [request] :as ctx}]
            (let [value  (get-in request [:json-params :value])
                  entity (db/write! conn value)]
              (when producer
                (messaging/produce! producer "entities" (str (:id entity)) entity))
              (assoc ctx :response (json-response 201 entity))))})

(defn- get-entity-interceptor [conn]
  {:name  ::get-entity
   :enter (fn [{:keys [request] :as ctx}]
            (let [id     (get-in request [:path-params :id])
                  entity (db/read-by-id (d/db conn) id)]
              (if entity
                (assoc ctx :response (json-response 200 entity))
                (assoc ctx :response {:status 404
                                      :headers {"Content-Type" "text/plain"}
                                      :body    "Not found"}))))})

(defn- health-interceptor []
  {:name  ::health
   :enter (fn [ctx]
            (assoc ctx :response {:status 200
                                   :headers {"Content-Type" "text/plain"}
                                   :body    "ok"}))})

(defn build
  "Returns a Pedestal route table. producer may be nil (routes still work; no Kafka events emitted)."
  [conn producer]
  (route/expand-routes
    #{["/entities"     :post [(body-params/body-params) (post-entity-interceptor conn producer)]
       :route-name ::post-entity]
      ["/entities/:id" :get  [(get-entity-interceptor conn)]
       :route-name ::get-entity]
      ["/health"       :get  [(health-interceptor)]
       :route-name ::health]}))
```

- [ ] **Step 4: Run tests and confirm they pass**

```bash
cd peer
clojure -M:test -m cognitect.test-runner -d test
# Expected:
# Running tests in #{"test"}
# ...
# 7 tests, 9 assertions, 0 failures, 0 errors.
cd ..
```

- [ ] **Step 5: Create peer/src/peer/core.clj**

```clojure
(ns peer.core
  (:require [datomic.api :as d]
            [io.pedestal.http :as http]
            [peer.db :as db]
            [peer.messaging :as messaging]
            [peer.routes :as routes])
  (:gen-class))

(defn- env [k default]
  (or (System/getenv k) default))

(defn -main [& _]
  (let [db-uri     (env "DATOMIC_DB_URI"
                        "datomic:sql://monitoring?jdbc:postgresql://postgres:5432/datomic?user=datomic&password=datomic")
        kafka-srv  (env "KAFKA_BOOTSTRAP_SERVERS" "kafka:29092")
        port       (Integer/parseInt (env "PORT" "8080"))]

    (println "Connecting to Datomic:" db-uri)
    (d/create-database db-uri)
    (let [conn     (d/connect db-uri)
          _        (db/ensure-schema! conn)
          producer (messaging/make-producer kafka-srv)
          consumer (messaging/make-consumer kafka-srv "peer-consumer")]

      (println "Starting Kafka consumer on" kafka-srv)
      (messaging/start-consumer! consumer ["entities"]
                                  (fn [k v]
                                    (println "Consumed entity:" k)))

      (.addShutdownHook (Runtime/getRuntime)
                        (Thread. #(messaging/stop-consumer! consumer)))

      (println "Starting API on port" port)
      (-> {::http/routes (routes/build conn producer)
           ::http/type   :jetty
           ::http/port   port
           ::http/join?  true}
          http/create-server
          http/start))))
```

- [ ] **Step 6: Create peer/Dockerfile**

```dockerfile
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
```

- [ ] **Step 7: Create peer/jmx-exporter-config.yml** (mounted into the peer container)

```yaml
startDelaySeconds: 0
lowercaseOutputName: true
lowercaseOutputLabelNames: true

whitelistObjectNames:
  - "datomic*:*"
  - "java.lang:type=Memory"
  - "java.lang:type=GarbageCollector,*"
  - "java.lang:type=Threading"

rules:
  - pattern: 'java.lang<type=Memory><HeapMemoryUsage>(\w+)'
    name: jvm_heap_memory_$1_bytes
    labels:
      service: datomic-peer

  - pattern: 'java.lang<type=GarbageCollector, name=(.+)><>CollectionTime'
    name: jvm_gc_collection_time_ms
    labels:
      gc: $1
      service: datomic-peer

  - pattern: 'datomic.*<.*><>(\w+)'
    name: datomic_peer_$1
    labels:
      service: datomic-peer
    attrNameSnakeCase: true
```

- [ ] **Step 8: Add peer service to docker-compose.yml**

Add after `kafka-init` service block:

```yaml
  peer:
    build:
      context: ./peer
    environment:
      DATOMIC_DB_URI: "datomic:sql://monitoring?jdbc:postgresql://postgres:5432/datomic?user=datomic&password=datomic"
      KAFKA_BOOTSTRAP_SERVERS: "kafka:29092"
      PORT: "8080"
      JAVA_TOOL_OPTIONS: "${PEER_JAVA_OPTS:--Xms512m -Xmx1g}"
    volumes:
      - ./peer/jmx-exporter-config.yml:/opt/jmx_exporter/config.yml:ro
    deploy:
      resources:
        limits:
          cpus: '${PEER_CPUS:-1}'
          memory: ${PEER_MEM:-2G}
    depends_on:
      transactor:
        condition: service_healthy
      kafka:
        condition: service_healthy
      kafka-init:
        condition: service_completed_successfully
    healthcheck:
      test: ["CMD-SHELL", "curl -f http://localhost:8080/health || exit 1"]
      interval: 5s
      timeout: 3s
      retries: 20
      start_period: 30s
    ports:
      - "8080:8080"
      - "9778:9778"
    networks:
      - datomic-monitoring
```

- [ ] **Step 9: Build and smoke-test the peer**

```bash
docker compose up postgres transactor kafka kafka-init peer -d --build
# Wait for peer to become healthy (~90s)
docker compose ps
# Expected: peer (healthy)

# Test write
curl -s -X POST http://localhost:8080/entities \
  -H "Content-Type: application/json" \
  -d '{"value":"hello-datomic"}' | python3 -m json.tool
# Expected: {"id": "<uuid>", "value": "hello-datomic"}

# Test read (replace <uuid> with the id from the write response)
curl -s http://localhost:8080/entities/<uuid> | python3 -m json.tool
# Expected: {"id": "<uuid>", "value": "hello-datomic"}

# Verify JMX metrics
curl -s http://localhost:9778/metrics | grep jvm_heap
# Expected: jvm_heap_memory_used_bytes{service="datomic-peer",...} <value>
```

- [ ] **Step 10: Commit**

```bash
docker compose down
git add peer/src/peer/routes.clj peer/src/peer/core.clj peer/test/peer/routes_test.clj \
        peer/Dockerfile peer/jmx-exporter-config.yml docker-compose.yml
git commit -m "feat: peer REST API (Pedestal) with Datomic and Kafka integration"
```

---

### Task 7: Prometheus + Grafana dashboards

**Files:**
- Create: `prometheus/prometheus.yml`
- Create: `grafana/provisioning/datasources/prometheus.yml`
- Create: `grafana/provisioning/dashboards/datomic.yml`
- Create: `grafana/dashboards/datomic-transactor.json`
- Create: `grafana/dashboards/datomic-peer.json`
- Create: `grafana/dashboards/kafka-broker.json`
- Modify: `docker-compose.yml` — add `prometheus` and `grafana` services

**Interfaces:**
- Produces: Prometheus scraping all three targets; Grafana at http://localhost:3000 with three pre-loaded dashboards

- [ ] **Step 1: Create prometheus/prometheus.yml**

```yaml
global:
  scrape_interval:     10s
  evaluation_interval: 10s

scrape_configs:
  - job_name: datomic-transactor
    static_configs:
      - targets: ['transactor:9779']

  - job_name: datomic-peer
    static_configs:
      - targets: ['peer:9778']

  - job_name: kafka
    static_configs:
      - targets: ['jmx-kafka:5556']
```

- [ ] **Step 2: Create grafana/provisioning/datasources/prometheus.yml**

```yaml
apiVersion: 1
datasources:
  - name: Prometheus
    type: prometheus
    uid: prometheus
    url: http://prometheus:9090
    isDefault: true
    access: proxy
    editable: false
```

- [ ] **Step 3: Create grafana/provisioning/dashboards/datomic.yml**

```yaml
apiVersion: 1
providers:
  - name: datomic-monitoring-stack
    folder: datomic-monitoring-stack
    type: file
    disableDeletion: true
    editable: true
    options:
      path: /var/lib/grafana/dashboards
```

- [ ] **Step 4: Create grafana/dashboards/datomic-transactor.json**

```json
{
  "annotations": {"list": []},
  "editable": true,
  "refresh": "10s",
  "schemaVersion": 38,
  "tags": ["datomic", "transactor"],
  "time": {"from": "now-30m", "to": "now"},
  "timepicker": {},
  "timezone": "browser",
  "title": "Datomic Transactor",
  "uid": "datomic-transactor",
  "version": 1,
  "panels": [
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "bytes"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 0},
      "id": 1,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "jvm_heap_memory_used_bytes{service=\"datomic-transactor\"}",
          "legendFormat": "heap used",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "jvm_heap_memory_max_bytes{service=\"datomic-transactor\"}",
          "legendFormat": "heap max",
          "refId": "B"
        }
      ],
      "title": "JVM Heap",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "ms"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 0},
      "id": 2,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "rate(jvm_gc_collection_time_ms{service=\"datomic-transactor\"}[1m])",
          "legendFormat": "GC time/s ({{gc}})",
          "refId": "A"
        }
      ],
      "title": "GC Collection Time Rate",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 8},
      "id": 3,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_objectcacherequests{service=\"datomic-transactor\"}",
          "legendFormat": "cache requests",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_objectcachemissedrequests{service=\"datomic-transactor\"}",
          "legendFormat": "cache misses",
          "refId": "B"
        }
      ],
      "title": "Object Cache (Transactor Segment Cache)",
      "description": "Note: metric names are generated from Datomic JMX MBeans. If panels show no data, run: curl http://localhost:9779/metrics | grep datomic to find the actual metric names.",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 8},
      "id": 4,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_indexerdatoms{service=\"datomic-transactor\"}",
          "legendFormat": "indexing datoms",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_indexermsec{service=\"datomic-transactor\"}",
          "legendFormat": "indexing msec",
          "refId": "B"
        }
      ],
      "title": "Indexer",
      "description": "If panels show no data, verify metric names with: curl http://localhost:9779/metrics | grep datomic_transactor_index",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "bytes"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 16},
      "id": 5,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_storagegetbytes{service=\"datomic-transactor\"}",
          "legendFormat": "storage get bytes",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_storageputbytes{service=\"datomic-transactor\"}",
          "legendFormat": "storage put bytes",
          "refId": "B"
        }
      ],
      "title": "Storage I/O",
      "description": "If panels show no data, verify with: curl http://localhost:9779/metrics | grep datomic_transactor_storage",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 16},
      "id": 6,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_transactor_remotepeers{service=\"datomic-transactor\"}",
          "legendFormat": "connected peers",
          "refId": "A"
        }
      ],
      "title": "Connected Peers",
      "type": "timeseries"
    }
  ]
}
```

- [ ] **Step 5: Create grafana/dashboards/datomic-peer.json**

```json
{
  "annotations": {"list": []},
  "editable": true,
  "refresh": "10s",
  "schemaVersion": 38,
  "tags": ["datomic", "peer"],
  "time": {"from": "now-30m", "to": "now"},
  "timepicker": {},
  "timezone": "browser",
  "title": "Datomic Peer",
  "uid": "datomic-peer",
  "version": 1,
  "panels": [
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "bytes"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 0},
      "id": 1,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "jvm_heap_memory_used_bytes{service=\"datomic-peer\"}",
          "legendFormat": "heap used",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "jvm_heap_memory_max_bytes{service=\"datomic-peer\"}",
          "legendFormat": "heap max",
          "refId": "B"
        }
      ],
      "title": "Peer JVM Heap",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "ms"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 0},
      "id": 2,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "rate(jvm_gc_collection_time_ms{service=\"datomic-peer\"}[1m])",
          "legendFormat": "GC time/s ({{gc}})",
          "refId": "A"
        }
      ],
      "title": "Peer GC Rate",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 8},
      "id": 3,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_peer_objectcacherequests{service=\"datomic-peer\"}",
          "legendFormat": "peer cache requests",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "datomic_peer_objectcachemissedrequests{service=\"datomic-peer\"}",
          "legendFormat": "peer cache misses",
          "refId": "B"
        }
      ],
      "title": "Peer Cache (Segment Cache)",
      "description": "If no data: curl http://localhost:9778/metrics | grep datomic_peer",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 8},
      "id": 4,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "jvm_threads_currentthreadcount{service=\"datomic-peer\"}",
          "legendFormat": "current threads",
          "refId": "A"
        }
      ],
      "title": "Peer Thread Count",
      "type": "timeseries"
    }
  ]
}
```

- [ ] **Step 6: Create grafana/dashboards/kafka-broker.json**

```json
{
  "annotations": {"list": []},
  "editable": true,
  "refresh": "10s",
  "schemaVersion": 38,
  "tags": ["kafka", "broker"],
  "time": {"from": "now-30m", "to": "now"},
  "timepicker": {},
  "timezone": "browser",
  "title": "Kafka Broker",
  "uid": "kafka-broker",
  "version": 1,
  "panels": [
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 0},
      "id": 1,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_server_broker_topic_metrics_messagesinpersec_rate{service=\"kafka-broker\"}",
          "legendFormat": "messages in/s",
          "refId": "A"
        }
      ],
      "title": "Messages In/s",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "bytes"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 0},
      "id": 2,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_server_broker_topic_metrics_bytesinpersec_rate{service=\"kafka-broker\"}",
          "legendFormat": "bytes in/s",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_server_broker_topic_metrics_bytesoutpersec_rate{service=\"kafka-broker\"}",
          "legendFormat": "bytes out/s",
          "refId": "B"
        }
      ],
      "title": "Broker Bytes In/Out",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "bytes"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 0, "y": 8},
      "id": 3,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_jvm_heap_used_bytes{service=\"kafka-broker\"}",
          "legendFormat": "heap used",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_jvm_heap_max_bytes{service=\"kafka-broker\"}",
          "legendFormat": "heap max",
          "refId": "B"
        }
      ],
      "title": "Kafka Broker JVM Heap",
      "type": "timeseries"
    },
    {
      "datasource": {"type": "prometheus", "uid": "prometheus"},
      "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}, "unit": "short"}, "overrides": []},
      "gridPos": {"h": 8, "w": 12, "x": 12, "y": 8},
      "id": 4,
      "options": {"legend": {"displayMode": "list", "placement": "bottom"}, "tooltip": {"mode": "multi"}},
      "targets": [
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_coordinator_group_numgroups{service=\"kafka-broker\"}",
          "legendFormat": "consumer groups",
          "refId": "A"
        },
        {
          "datasource": {"type": "prometheus", "uid": "prometheus"},
          "expr": "kafka_coordinator_group_numoffsets{service=\"kafka-broker\"}",
          "legendFormat": "committed offsets",
          "refId": "B"
        }
      ],
      "title": "Consumer Groups",
      "type": "timeseries"
    }
  ]
}
```

- [ ] **Step 7: Add prometheus and grafana services to docker-compose.yml**

Add after `jmx-kafka` service block:

```yaml
  prometheus:
    image: prom/prometheus:latest
    volumes:
      - ./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro
    command: "--config.file=/etc/prometheus/prometheus.yml"
    deploy:
      resources:
        limits:
          cpus: '${PROMETHEUS_CPUS:-0.5}'
          memory: ${PROMETHEUS_MEM:-512M}
    ports:
      - "9090:9090"
    networks:
      - datomic-monitoring

  grafana:
    image: grafana/grafana:latest
    environment:
      GF_SECURITY_ADMIN_PASSWORD: admin
      GF_USERS_ALLOW_SIGN_UP: "false"
    volumes:
      - ./grafana/provisioning:/etc/grafana/provisioning:ro
      - ./grafana/dashboards:/var/lib/grafana/dashboards:ro
    deploy:
      resources:
        limits:
          cpus: '${GRAFANA_CPUS:-0.5}'
          memory: ${GRAFANA_MEM:-256M}
    depends_on:
      - prometheus
    ports:
      - "3000:3000"
    networks:
      - datomic-monitoring
```

- [ ] **Step 8: Verify Prometheus targets and Grafana dashboards**

```bash
docker compose up prometheus grafana -d
# Wait ~10s

# Check all Prometheus targets are UP
curl -s 'http://localhost:9090/api/v1/targets' | python3 -m json.tool | grep '"health"'
# Expected: three "health": "up" entries (datomic-transactor, datomic-peer, kafka)

# Open Grafana
# http://localhost:3000  (admin / admin)
# Navigate: Dashboards > datomic-monitoring-stack
# Expected: three dashboards load with data after ~30s
```

- [ ] **Step 9: Commit**

```bash
docker compose down
git add prometheus/ grafana/ docker-compose.yml
git commit -m "feat: add Prometheus scraping and Grafana dashboards"
```

---

### Task 8: End-to-end smoke test

**Files:** none (verification only)

**Goal:** Confirm the full stack starts cleanly from `docker compose up --build` and all services reach healthy state.

- [ ] **Step 1: Full clean build**

```bash
docker compose down -v
docker compose up --build -d
```

- [ ] **Step 2: Wait for all services to be healthy**

```bash
watch docker compose ps
# Wait until all services show status "healthy" or "exited 0" (kafka-init)
# Expected services and statuses:
# postgres      - healthy
# transactor    - healthy
# kafka         - healthy
# kafka-init    - exited (0)
# jmx-kafka     - running
# peer          - healthy
# prometheus    - running
# grafana       - running
```

- [ ] **Step 3: Test write and read round-trip**

```bash
# Write an entity
ENTITY=$(curl -s -X POST http://localhost:8080/entities \
  -H "Content-Type: application/json" \
  -d '{"value":"smoke-test"}')
echo "$ENTITY"
# Expected: {"id":"<uuid>","value":"smoke-test"}

# Extract id and read back
ID=$(echo "$ENTITY" | python3 -c "import sys,json; print(json.load(sys.stdin)['id'])")
curl -s "http://localhost:8080/entities/$ID" | python3 -m json.tool
# Expected: {"id":"<uuid>","value":"smoke-test"}
```

- [ ] **Step 4: Verify all three Prometheus targets are UP**

```bash
curl -s 'http://localhost:9090/api/v1/targets' \
  | python3 -c "import sys,json; [print(t['labels']['job'], t['health']) for t in json.load(sys.stdin)['data']['activeTargets']]"
# Expected:
# datomic-transactor up
# datomic-peer up
# kafka up
```

- [ ] **Step 5: Verify transactor JMX metrics include Datomic-specific metrics**

```bash
curl -s http://localhost:9779/metrics | grep -i datomic | head -10
# Expected: at least some datomic_transactor_* lines (specific names depend on Datomic version)
# If empty: Datomic MBean domain differs from "datomic*". Run:
#   docker compose exec transactor java -jar /opt/jmx_exporter/jmx_prometheus_javaagent.jar
# or check what JMX domains are exposed via jconsole/jmxterm.
```

- [ ] **Step 6: Open Grafana and verify dashboards load**

```
http://localhost:3000  (admin / admin)
Dashboards > datomic-monitoring-stack > Datomic Transactor
```

JVM Heap and GC panels should show data immediately. Datomic-specific panels (Object Cache, Indexer, Storage I/O) will show data once the Datomic transactor has processed transactions. Write a few entities and refresh:

```bash
for i in $(seq 1 20); do
  curl -s -X POST http://localhost:8080/entities \
    -H "Content-Type: application/json" \
    -d "{\"value\":\"item-$i\"}" > /dev/null
done
```

- [ ] **Step 7: Final commit**

```bash
docker compose down
git add .
git commit -m "chore: end-to-end verified — all services healthy, round-trip write/read confirmed"
```

---

## Self-Review

**1. Spec coverage:**
- ✅ PostgreSQL storage backend — Task 1
- ✅ Transactor with JMX javaagent on :9779 — Task 2
- ✅ Kafka KRaft single-node, topic `entities` created explicitly — Task 3
- ✅ Peer – Datomic layer with TDD — Task 4
- ✅ Peer – Kafka producer + consumer — Task 5
- ✅ Peer – Pedestal REST API (`POST /entities`, `GET /entities/:id`, `GET /health`) with TDD — Task 6
- ✅ Peer JMX javaagent on :9778 — Task 6
- ✅ Prometheus scraping all three targets — Task 7
- ✅ Three pre-provisioned Grafana dashboards — Task 7
- ✅ `docker compose up --build` end-to-end smoke test — Task 8
- ✅ `.gitignore` excludes zip and `local-repo/` — Task 1
- ✅ `scripts/extract-peer-deps.sh` for private Datomic jars — Task 1
- ✅ `CLAUDE.md` with setup prerequisites — Task 1

**2. Placeholder scan:** No TBD, TODO, or "similar to" references. Datomic JMX metric names in Grafana panels include inline notes (curl commands) for discovery in case MBean domains differ.

**3. Type consistency:**
- `(db/write! conn value)` → `{:id uuid, :value string}` — consistent in db.clj, routes.clj, and routes_test.clj
- `(db/read-by-id db id-str)` → `{:id string, :value string}` or `nil` — consistent across db.clj, routes.clj, routes_test.clj
- `(messaging/produce! producer topic key value-map)` — consistent in messaging.clj, routes.clj, routes_test.clj (via nil producer)
- `(routes/build conn producer)` — consistent in routes.clj and routes_test.clj
