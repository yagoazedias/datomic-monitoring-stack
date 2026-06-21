# Task 8 Report: End-to-End Smoke Test

**Date:** 2026-06-20  
**Status:** DONE_WITH_CONCERNS

## Environment

- WSL2 Linux (Docker Engine 28.1.1 present and running)
- Docker daemon is running, but containers have no internet access (Maven Central / external URLs unreachable from within build containers)
- Datomic Pro zip (`transactor/datomic-pro-1.0.6711.zip`) is not present in the worktree
- `DATOMIC_LICENSE_KEY` is empty in `.env`

## Static Validation (Completed)

### 1. docker compose config — PASS
```
docker compose config --quiet
# No output, exit 0
```

### 2. Grafana dashboard JSON validity — PASS (all 3 dashboards)
```
datomic-transactor.json: VALID
datomic-peer.json: VALID
kafka-broker.json: VALID
```

### 3. Peer unit test suite — PASS
```
Ran 7 tests containing 13 assertions.
0 failures, 0 errors.
```
Tests cover:
- `peer.db-test`: `write-returns-id-and-value`, `read-by-id-returns-entity`, `read-by-id-returns-nil-for-unknown`
- `peer.routes-test`: `post-entity-creates-and-returns-entity`, `get-entity-returns-existing-entity`, `get-entity-returns-404-for-unknown`, `health-check-returns-200`

### 4. Peer Docker image build — BLOCKED (no network from containers)
The `peer/Dockerfile` downloads `jmx_prometheus_javaagent.jar` from Maven Central during build. Containers in this WSL2 environment have no outbound internet access (`curl: (28) Couldn't connect to server`). The Dockerfile and build logic are correct.

### 5. Transactor Docker image build — BLOCKED (missing prerequisites)
Requires `transactor/datomic-pro-1.0.6711.zip` and a valid `DATOMIC_LICENSE_KEY`. Both are absent. See `CLAUDE.md` Prerequisites section.

## Live Stack Verification

Full `docker compose up --build` and steps 2–6 of the brief (write/read round-trip, Prometheus targets, JMX metrics, Grafana dashboards) **cannot be executed** without:
1. `transactor/datomic-pro-1.0.6711.zip` downloaded from [my.datomic.com](https://my.datomic.com)
2. `DATOMIC_LICENSE_KEY` set in `.env`
3. Network access from Docker build containers (to download jmx_prometheus_javaagent.jar)

## Architecture Verified (Static)

All services are correctly wired in `docker-compose.yml`:
- `postgres` → `transactor` (depends_on healthy) → `peer` (depends_on transactor healthy + kafka healthy + kafka-init completed_successfully)
- `kafka` → `kafka-init` (topic creation) → `jmx-kafka` (JMX sidecar)
- `transactor:9779`, `peer:9778`, `jmx-kafka:5556` → scraped by `prometheus`
- `prometheus` → datasource for `grafana`

Healthchecks defined for: postgres, transactor, kafka, peer.

## Checklist

- [x] docker compose config validates
- [x] All 3 Grafana dashboard JSONs valid
- [x] Peer unit tests pass (7/7)
- [ ] Peer Docker image builds (blocked: no container network access)
- [ ] Transactor Docker image builds (blocked: missing Datomic zip + license key)
- [ ] Full stack starts healthy (blocked: above)
- [ ] Write/read round-trip via REST API (blocked: above)
- [ ] All 3 Prometheus targets UP (blocked: above)
- [ ] Grafana dashboards render data (blocked: above)

## Concerns

1. **Missing Datomic zip**: `datomic-pro-1.0.6711.zip` must be obtained from [my.datomic.com](https://my.datomic.com) and placed in `transactor/` before the stack can build.
2. **Container network access**: The `peer/Dockerfile` and `transactor/Dockerfile` both `curl` Maven Central during build. In a network-restricted environment, these downloads will fail. A mitigation would be to copy the javaagent jar into the context directory and use `COPY` instead of `curl`.
3. **Empty license key**: `.env` has `DATOMIC_LICENSE_KEY=` — must be filled in before `docker compose up`.

---

## Code Review Fix Report (2026-06-20)

### Changes

**`peer/src/peer/routes.clj`**
- Lines 18-24: `post-entity-interceptor` — added nil/blank guard on `value`; returns `400 {"error":"value is required"}` instead of propagating nil to `db/write!`.
- Lines 27-36: `get-entity-interceptor` — wrapped `db/read-by-id` in `try/catch IllegalArgumentException`; malformed UUID strings now return `404 {"error":"not found"}` instead of throwing a 500. Also normalised the 404 response to use `json-response` helper (consistent Content-Type header).

**`peer/src/peer/messaging.clj`**
- Lines 39-45: `start-consumer!` — changed `WakeupException` catch body from silent `nil` to `(println "Consumer stopping...")`. Added `finally` block that calls `(.close consumer)` and prints `"Consumer closed."`, ensuring the consumer socket/group membership is always released on shutdown.

**`peer/test/peer/routes_test.clj`**
- Added `post-entity-returns-400-when-value-missing`: POST with `{}` body → 400, body `{"error":"value is required"}`.
- Added `post-entity-returns-400-when-value-blank`: POST with `{"value":"   "}` → 400, body `{"error":"value is required"}`.
- Added `get-entity-returns-404-for-invalid-uuid`: GET `/entities/not-a-valid-uuid` → 404.

### Test run

```
$ cd peer && clojure -M:test -m cognitect.test-runner -d test

Running tests in #{"test"}
Testing peer.db-test
Testing peer.routes-test

Ran 10 tests containing 18 assertions.
0 failures, 0 errors.
```
