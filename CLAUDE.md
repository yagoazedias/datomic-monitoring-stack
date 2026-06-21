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
