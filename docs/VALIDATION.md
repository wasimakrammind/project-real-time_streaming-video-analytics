# Execution status

Validation is recorded honestly: local simulation evidence is not evidence that Kafka or Spark ran, and every row below says how it was checked.

| Check | Status |
|---|---|
| Core pipeline and HTTP behavioral tests | Passed (17 cases, including event-time KPI window and distributed staleness) |
| Deterministic 14,400-event scenario | Passed: alert fired, anomaly detected, recovered |
| Live dashboard (local mode) | Verified in a browser: telemetry, incident injection, resolved incident visible |
| **Kafka → Spark → Delta runtime** | **Passed** on a clean Docker run (see below) |
| Distributed acceptance script | `scripts/verify_distributed.py` passed twice: once before and once after the fixes listed below |
| Spark restart recovery | Passed: recreated the Spark container; it resumed from Delta checkpoints and kept publishing |
| dbt/DuckDB build | Passed: 2 models + 7 data tests; dbt-core 1.9.10, adapter 1.9.6, DuckDB 1.2.2 |
| Automated batch launcher (`--once`) | Passed; daily model reconciles 14,400 samples across 6 CDN/region rows |
| Terraform initialization and validation | Passed on Windows; no resources applied. Also run by the CI workflow |
| Docker Compose configuration | Passed static validation and a full runtime start |
| Animated architecture SVG | `check.py` from animdiagram: ok (no errors or warnings) |
| Snowflake | Implemented; not executed without account credentials |
| GitHub Actions | `Validate platform` runs on every push; `Distributed acceptance` is manual (`workflow_dispatch`) |

## Distributed run (Linux Docker engine)

From empty volumes: `docker compose up --build -d`, then `python scripts/verify_distributed.py --timeout 900`.

- Kafka topic `playback`: 3 partitions, replication factor 1; Spark Kafka offset backlog 0.
- Delta transaction-log entries: bronze 42, silver 41, gold 11.
- Alert `cdn-b / us-east` fired at 7.7% rebuffer and resolved at 1.3%, 126 s later.
- Dashboard: 55–59 events/s, 6 CDN/region groups, not stale; screenshot in `dashboard-distributed.png`.
- Evidence: `distributed-evidence.json` (firing and recovery snapshots, Kafka metadata, `/metrics`) and `compose-runtime.log`.

The run used a Linux Docker engine in a sandbox whose outbound HTTPS goes through an inspecting proxy. Only for that sandbox, the build stages also trusted the proxy certificate. The repository's `Dockerfile`, `Dockerfile.spark` and `compose.yaml` are otherwise exactly what ran. On Docker Desktop, run `./start-distributed.ps1`; it performs the same steps and writes the same evidence files.

## Defects found by the distributed run, and their fixes

1. **Kafka could not start.** Its data volume was mounted at `/tmp/kraft-combined-logs`, a path absent from the image, so Docker created it owned by root while Kafka runs as `appuser`: `AccessDeniedException ... bootstrap.checkpoint.tmp`. The volume now mounts at `/var/lib/kafka/data`, which the image owns for `appuser`.
2. **The Spark image downloaded its jars from Maven on every container start.** The Kafka connector and Delta jars are now resolved at image build time (`/opt/ivy/jars`), and Spark starts with `--jars`.
3. **The dashboard understated traffic and flickered stale.** Its 60-second KPI window and alert evaluation used wall-clock time, but distributed results arrive 35–55 s after the events. With the old window the dashboard showed 3–23 events/s, empty CDN rows and a stale flag that toggled on and off. The window now ends at the newest processed event time, capped at 300 s behind the wall clock, and the distributed dashboard flags stale after 45 s. After the fix it showed 55–59 events/s, matching the producer's 60/s.
4. **The gold Delta MERGE scanned the whole gold table every batch.** Its cost grew with history. The merge condition now carries the batch's minimum `window_start` as a literal, so Delta can skip files of older windows.

## Measured latency

Event time to dashboard: 35–55 s. Gold micro-batch: 17–20 s with four streaming queries sharing `local[2]`. This is a laptop-sized single-container Spark, not a performance claim.

## Batch installation

The initial unconstrained dbt dependency resolution hit Windows' path-length limit in a newer dependency. The project pins dbt-core 1.9.10, dbt-duckdb 1.9.6 and DuckDB 1.2.2; that set installs and builds on Windows and Linux. Initial package installation requires network access; subsequent local builds require no cloud credentials.

Executed evidence: `dbt-run-results.json` and `daily-qoe-sample.csv` in this directory.
