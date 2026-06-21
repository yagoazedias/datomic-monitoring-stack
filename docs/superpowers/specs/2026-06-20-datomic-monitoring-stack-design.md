# datomic-monitoring-stack — Design Spec

**Date:** 2026-06-20
**Status:** Approved

---

## Overview

A self-contained Docker Compose stack with Datomic Pro, Kafka, and a Clojure Pedestal peer application, with full observability via Prometheus and Grafana. The peer integrates both Datomic (persistence) and Kafka (messaging) in a single flow: writing an entity persists it to Datomic and produces an event to Kafka; a background consumer thread processes those events. All JVM metrics (transactor, peer, Kafka broker) are scraped by Prometheus and displayed in pre-provisioned Grafana dashboards.

---

## Goals

- Run Datomic Pro (transactor + peer) fully in Docker with a single `docker compose up`
- Expose **transactor-side** Datomic metrics (indexing, object cache, storage I/O, JVM) via JMX → Prometheus
- Expose **peer-side** metrics (peer cache, JVM, Kafka consumer lag) via JMX → Prometheus
- Run a single-node Kafka broker (KRaft) with full JMX metrics
- Provide a Clojure Pedestal REST API that integrates both Datomic and Kafka
- Pre-provision Grafana dashboards — no manual setup required

## Non-Goals

- Load testing or benchmarking (see datomic-benchmark)
- Multi-node Kafka clusters (see kafka-monitoring-stack-docker-compose)
- Datomic Cloud or Datomic Local (uses Datomic Pro with PostgreSQL storage)
- SASL/TLS for Kafka
- Schema Registry, Kafka Connect, ksqlDB

---

## Architecture

```
┌────────────────────────────────────────────────────────────────────┐
│                         docker-compose.yml                         │
│                                                                    │
│  ┌──────────┐  ┌─────────────────┐                                │
│  │PostgreSQL│◄─│   Transactor    │                                │
│  │  :5432   │  │  JMX → :9779   │                                │
│  └──────────┘  └───────┬─────────┘                                │
│                        │ datomic:sql://                            │
│               ┌────────▼──────────────────────┐                   │
│               │       Peer (Clojure)           │                   │
│               │  Pedestal REST → :8080         │◄──┐              │
│               │  JMX → :9778                  │   │              │
│               └────────┬──────────────────────┘   │              │
│                        │ produce/consume            │ consume      │
│               ┌────────▼──────────────────────┐   │              │
│               │          Kafka                 │───┘              │
│               │  KRaft single-node → :9092     │                  │
│               │  JMX → :9991                  │                  │
│               └────────┬──────────────────────┘                   │
│                        │ JMX remote                                │
│               ┌────────▼──────────────────────┐                   │
│               │       jmx-kafka               │                   │
│               │  sidecar exporter → :5556     │                   │
│               └────────┬──────────────────────┘                   │
│                        │                                           │
│  ┌──────────┐  ┌───────▼──────────────────────────────────────┐   │
│  │ Grafana  │◄─│              Prometheus :9090                 │   │
│  │  :3000   │  │  scrape: :9779, :9778, jmx-kafka:5556        │   │
│  └──────────┘  └──────────────────────────────────────────────┘   │
└────────────────────────────────────────────────────────────────────┘
```

---

## Services

| Service | Image | Ports | Role |
|---|---|---|---|
| `postgres` | `postgres:16` | 5432 (internal) | Datomic storage backend |
| `transactor` | Custom (JDK + Datomic + jmx javaagent) | 4334, 9779 | Datomic single writer |
| `kafka` | `confluentinc/cp-kafka` KRaft | 9092, 9991 | Single-node Kafka broker |
| `jmx-kafka` | `sscaling/jmx-prometheus-exporter` | 5556 | Kafka JMX → Prometheus bridge |
| `peer` | Custom (Clojure + Pedestal + jmx javaagent) | 8080, 9778 | REST API, Datomic peer, Kafka client |
| `prometheus` | `prom/prometheus` | 9090 | Metrics scraping |
| `grafana` | `grafana/grafana` | 3000 | Dashboards |

### Startup order

```
postgres → transactor → kafka → peer → prometheus → grafana
                                  ↑
                              jmx-kafka
```

Healthchecks gate each dependency: `transactor` waits for `postgres`; `peer` waits for `transactor` (healthcheck on :4334) and `kafka`.

---

## JMX Metrics Strategy

### Transactor — javaagent embedded

`jmx_prometheus_javaagent.jar` is added to the transactor Docker image and injected at startup:

```bash
exec bin/transactor \
  -javaagent:/opt/jmx_exporter/jmx_prometheus_javaagent.jar=9779:/opt/jmx_exporter/config.yml \
  ${TRANSACTOR_JAVA_OPTS} \
  /tmp/transactor.properties
```

Captured MBean domains:
- `datomic:*` — all Datomic transactor MBeans
- `java.lang:type=Memory` — JVM heap
- `java.lang:type=GarbageCollector,*` — GC pause times
- `java.lang:type=Threading` — thread counts
- `java.lang:type=OperatingSystem` — CPU/memory

### Kafka — JMX sidecar

Confluent's `cp-kafka` image exposes JMX on `KAFKA_JMX_PORT=9991`. A separate `jmx-kafka` container runs `sscaling/jmx-prometheus-exporter`, connecting to `kafka:9991` and exposing metrics on `:5556`. JMX config follows the same template used in `kafka-monitoring-stack-docker-compose`.

### Peer — javaagent embedded

Same approach as the transactor. `jmx_prometheus_javaagent.jar` attached to the Clojure peer JVM, exposing metrics on `:9778`. In addition to `java.lang:*`, the peer exposes Datomic's peer-side MBeans (peer cache hit rate, segment cache count).

---

## Datomic Schema

Minimal generic schema — keeps the focus on infrastructure, not domain modeling:

```clojure
[{:db/ident       :entity/id
  :db/valueType   :db.type/uuid
  :db/cardinality :db.cardinality/one
  :db/unique      :db.unique/identity}

 {:db/ident       :entity/value
  :db/valueType   :db.type/string
  :db/cardinality :db.cardinality/one}]
```

Schema is transacted on first startup; idempotent on restart.

---

## Peer Application (Clojure + Pedestal)

### REST API

| Method | Route | Description |
|---|---|---|
| `POST` | `/entities` | Body `{"value":"..."}` → generates UUID, writes to Datomic, produces to Kafka |
| `GET` | `/entities/:id` | Reads entity by UUID from Datomic via `d/q` |
| `GET` | `/health` | Returns 200 when Datomic connection is live |

### Write flow

```
POST /entities {"value": "hello"}
  1. Generate random UUID
  2. d/transact → Datomic ([:db/add "id" :entity/id uuid] [:db/add "id" :entity/value value])
  3. Kafka produce → topic "entities", key=uuid, value=JSON {"id":uuid,"value":value}
  4. Return 201 {"id": uuid, "value": "hello"}
```

### Read flow

```
GET /entities/550e8400-...
  1. d/q [:find ?v :where [?e :entity/id uuid] [?e :entity/value ?v]] (d/db conn)
  2. Return 200 {"id": uuid, "value": "hello"} or 404
```

### Consumer

A background thread starts on application boot, subscribes to the `entities` topic (consumer group `peer-consumer`), and logs received events. Serves as proof the full Kafka round-trip works and generates consumer metrics (lag, fetch rate) visible in Grafana.

### Source layout

| File | Responsibility |
|---|---|
| `peer/src/peer/core.clj` | Entrypoint: connect Datomic, start Kafka consumer, start Pedestal server |
| `peer/src/peer/db.clj` | Datomic schema definition, `write!`, `read-by-id` |
| `peer/src/peer/messaging.clj` | Kafka producer, consumer loop |
| `peer/src/peer/routes.clj` | Pedestal route table and interceptors |

### Dependencies (deps.edn)

- `com.datomic/datomic-pro` — peer library (from local-repo, same pattern as datomic-benchmark)
- `io.pedestal/pedestal.service` — HTTP server
- `io.pedestal/pedestal.jetty` — Jetty adapter
- `org.apache.kafka/kafka-clients` — Kafka producer/consumer
- `cheshire` — JSON encoding

---

## Kafka Configuration

Single-node KRaft (no ZooKeeper). Topic `entities` is created explicitly on startup via a `kafka-topics --create` init container to avoid relying on `auto.create.topics.enable`. 1 partition, replication factor 1.

Key environment variables:
```
KAFKA_NODE_ID: 1
KAFKA_PROCESS_ROLES: broker,controller
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:29093
KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
KAFKA_JMX_PORT: 9991
```

---

## Prometheus Configuration

Three scrape targets:

```yaml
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

---

## Grafana Dashboards

Three pre-provisioned dashboards (JSON files committed to the repo):

| Dashboard | Key panels |
|---|---|
| **datomic-transactor** | Transaction rate, indexing backlog, object cache hit rate, storage get/put latency, JVM heap, GC pause |
| **datomic-peer** | Peer cache hit rate, segment count, Kafka messages consumed/s, JVM heap, GC pause |
| **kafka-broker** | Messages in/s, bytes in/out, consumer group lag, under-replicated partitions, JVM heap |

Grafana available at `http://localhost:3000` (credentials: `admin/admin`).

---

## Project Structure

```
datomic-monitoring-stack/
├── docker-compose.yml
├── .env.example
├── .gitignore               # *.zip, .env, data/
├── CLAUDE.md
│
├── transactor/
│   ├── Dockerfile           # JDK + Datomic zip + jmx_prometheus_javaagent.jar
│   ├── transactor.properties
│   └── jmx-exporter-config.yml
│
├── peer/
│   ├── Dockerfile
│   ├── deps.edn
│   └── src/peer/
│       ├── core.clj
│       ├── db.clj
│       ├── messaging.clj
│       └── routes.clj
│
├── kafka/
│   └── jmx-exporter-config.yml
│
├── postgres/
│   └── init-datomic.sql
│
├── prometheus/
│   └── prometheus.yml
│
└── grafana/
    ├── provisioning/
    │   ├── datasources/prometheus.yml
    │   └── dashboards/datomic.yml
    └── dashboards/
        ├── datomic-transactor.json
        ├── datomic-peer.json
        └── kafka-broker.json
```

---

## Setup Prerequisites

1. Obtain Datomic Pro zip from [my.datomic.com](https://my.datomic.com) (free Starter license)
2. Place `datomic-pro-<version>.zip` in `transactor/`
3. Copy `.env.example` to `.env` and fill `DATOMIC_LICENSE_KEY`
4. `docker compose up --build`

The zip and `.env` are gitignored and must never be committed.

---

## Resource Limits (`.env.example` defaults)

| Service | CPU | RAM |
|---|---|---|
| `postgres` | 1 vCPU | 1 GB |
| `transactor` | 2 vCPU | 4 GB |
| `kafka` | 2 vCPU | 2 GB |
| `peer` | 1 vCPU | 2 GB |
| `prometheus` | 0.5 vCPU | 512 MB |
| `grafana` | 0.5 vCPU | 256 MB |
| `jmx-kafka` | 0.5 vCPU | 256 MB |
