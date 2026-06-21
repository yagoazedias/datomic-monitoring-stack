# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/).

## [Unreleased]

### Added
- Task 1: Repository scaffold — postgres service, `.gitignore`, `.env.example`, `scripts/extract-peer-deps.sh`, `CLAUDE.md`
- Task 2: Transactor service with JMX Prometheus javaagent on port 9779
- Task 3: Kafka KRaft single-node service, JMX sidecar (`jmx-kafka`), and `kafka-init` topic creation for `entities`
- Task 4: Peer Datomic layer — `db.clj` with `ensure-schema!`, `write!`, `read-by-id` (TDD)
- Task 5: Peer Kafka messaging layer — `messaging.clj` with `make-producer`, `produce!`, `start-consumer!`
- Task 6: Peer REST API — Pedestal service on `:8080` (`POST /entities`, `GET /entities/:id`, `GET /health`), JMX javaagent on `:9778`, Dockerfile
- Task 7: Prometheus scrape config for all three JMX targets; three pre-provisioned Grafana dashboards (Datomic Transactor, Datomic Peer, Kafka Broker)
- Task 8: End-to-end smoke test verification — static validation passed; live stack requires Datomic Pro zip and license key

### Fixed
- `POST /entities`: return 400 when `value` is missing or blank instead of propagating nil to `db/write!`
- `GET /entities/:id`: catch `IllegalArgumentException` from `UUID/fromString` on malformed input and return 404 instead of 500
- `start-consumer!`: close `KafkaConsumer` in a `finally` block on shutdown; log `WakeupException` instead of silently discarding it
