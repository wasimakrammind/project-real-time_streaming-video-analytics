# StreamScope — Real-Time Video Analytics

**Live demo:** https://streamscope-224716698579.us-central1.run.app/ (Google Cloud Run). Click **Inject CDN incident** and watch the `cdn-b / us-east` alert fire, then recover. The hosted demo runs the built-in Python engine; the Kafka / Spark / Delta path is shown under [Verified distributed run](#verified-distributed-run). The first visit after an idle period takes a few seconds to start.

Turn synthetic playback telemetry into live quality-of-experience metrics, CDN incident alerts, and historical reports. Built as a streaming-video engineering portfolio project, inspired by large streaming services; it does **not** reproduce NBCUniversal's internal systems or use their data.

![Animated StreamScope architecture: playback events flow through Kafka, Spark and Delta Lake to serving, alerts and the dashboard, with a daily batch to dbt and Snowflake](docs/architecture-animated.svg)

The animation loops through four acts: ingest → window → alert → batch. It is a CSS-only SVG that plays inside the GitHub README; the static map is in [docs/architecture.svg](docs/architecture.svg).

**Verified end to end:** the Kafka → Spark Structured Streaming → Delta Lake stack has been run in Docker. The producer's scheduled CDN incident fired a `cdn-b / us-east` alert, which resolved after delivery recovered. See [Verified distributed run](#verified-distributed-run).

## Run the working local demo

Requires Python 3.11+. No pip install, Docker, cloud account, or credentials required.

```sh
python -m streamscope.cli serve
```

Open **http://localhost:8501**. Click **Inject CDN incident**, watch `cdn-b / us-east` degrade, then click **Restore delivery**. The rolling window takes up to a minute to recover. Stop the server with Ctrl+C. Use `--port 8503` if 8501 is occupied.

The default rate is 60 events/second. Data persists in `data/serving.db`; use `--db data/new-demo.db` for a fresh run. SQLite is an intentional zero-dependency local substitute, not a Delta implementation. The dashboard identifies its active execution mode.

```mermaid
flowchart LR
  G[Python synthetic playback / CDN telemetry] --> K[Kafka: playback / 3 partitions]
  K --> B[Delta bronze: payload + offsets]
  B --> S[Spark: validate + event-time dedup]
  S --> Q[Delta quarantine: invalid records]
  S --> V[Delta silver: typed playback events]
  V --> W[Spark: 10s windows / 120s watermark]
  W --> D[Delta gold: window aggregates]
  W --> P[SQLite serving projection]
  P --> UI[Live dashboard + incident controls]
  P --> A[Alert evaluator + EWMA detector]
  UI --> M[Prometheus scrape + rules]
  P --> CSV[Gold CSV snapshot]
  CSV --> DBT[dbt / DuckDB daily reports]
  CSV --> SN[Optional Snowflake MERGE]
```

## Where the data comes from

All telemetry is **synthetic**: no real viewer, CDN or company data is used. A generator
(`streamscope/telemetry.py`) emits 60 playback events per second across 3 regions, 2 CDNs and 3 streams.
**Inject CDN incident** degrades only `us-east / cdn-b` for 90 seconds (higher startup time and
rebuffering, lower bitrate). An alert fires above 3 % rebuffering. **Restore delivery** ends the incident,
and the alert resolves once the rolling ratio drops below 1.5 %. Value ranges and the step-by-step button
flow are in [docs/DATA_AND_CONTROLS.md](docs/DATA_AND_CONTROLS.md).

## What is implemented

| Component | Implementation |
|---|---|
| Generator | Schema-versioned events, reproducible RNG, 3 streams, 3 regions, 2 CDNs, controlled incident |
| Local processing | Transactional raw/clean/window tables; permanent event-ID dedup; 120-second late-data policy |
| Distributed processing | Kafka → Spark Structured Streaming → Delta bronze/silver/gold, checkpoints, bounded dedup |
| Live serving | Custom browser dashboard, 2-second refresh, 60-second KPIs anchored to the newest processed event time, 10-minute trend chart |
| Alerts | >3% rebuffer threshold, 30-sample minimum, <1.5% recovery, one active incident per CDN/region |
| Anomaly detection | Per-CDN/region EWMA baseline and variance; z-score >3 after warm-up |
| Historical reporting | Automatic SQL rollup every 30 seconds; dbt/DuckDB models and data tests |
| Warehouse | Optional idempotent Snowflake gold loader, using your existing warehouse |
| Operations | Health endpoint, Prometheus metrics/rules, incident runbook, Docker Compose |
| Delivery | GitHub Actions tests/build, keyless continuous deployment to Cloud Run, local Docker Terraform example |

The EWMA model detects deviations; it is **not a validated predictor of future user impact**. Synthetic tests do not establish production precision, recall, or detection lead time.

## Share it publicly

**Permanent free link (Render).** `render.yaml` deploys the self-contained Python engine as a free web service: live synthetic telemetry, the **Inject CDN incident** button, alerts and anomaly signals. Fork or push this repo to GitHub, then in Render choose **New → Blueprint**, select the repository and click **Apply**. Render builds the `Dockerfile`, sets `PORT`, and serves the dashboard at `https://<service-name>.onrender.com`. Free instances sleep after about 15 minutes without visitors; the first request after that takes about a minute to wake the service and starts from fresh data. `RETENTION_MINUTES=30` keeps the SQLite file bounded by deleting raw and clean events older than 30 minutes. Kafka, Spark and Delta need more memory than a free instance offers, so the hosted link shows the local engine; the dashboard labels its mode.

**Google Cloud Run.** In [Cloud Shell](https://shell.cloud.google.com) (nothing to install), with a project that has billing enabled:

```sh
git clone https://github.com/wasimakrammind/project-real-time_streaming-video-analytics
cd project-real-time_streaming-video-analytics
gcloud run deploy streamscope --source . --region us-central1 --allow-unauthenticated \
  --no-cpu-throttling --min-instances 0 --max-instances 1 --cpu 1 --memory 512Mi \
  --set-env-vars RETENTION_MINUTES=10,SERVING_DB=/tmp/streamscope/serving.db
```

The command prints a `https://streamscope-….run.app` URL. Cloud Build builds the `Dockerfile`; accept the prompts to enable the APIs and create the Artifact Registry repository. `--no-cpu-throttling` keeps the background generator running between page polls. `--max-instances 1` makes every visitor see the same SQLite state. Cloud Run's `/tmp` lives in memory, so retention is 10 minutes. The instance scales to zero after it has been idle for a while, and the next visitor starts it again from fresh data. Light demo traffic normally fits in Cloud Run's free monthly allowance, but CPU stays billed while an instance is up. Set a budget alert, and delete the service with `gcloud run services delete streamscope --region us-central1` when you no longer need it.

**Continuous deployment from GitHub.** `.github/workflows/deploy.yml` redeploys the Cloud Run service whenever **Validate platform** passes on `main`, then smoke-tests `/health`. It authenticates with Workload Identity Federation, so no Google key is stored in GitHub. One-time setup, in Cloud Shell from the repo root: `bash scripts/setup-github-deploy.sh`. That creates a deploy-only service account and lets only this repository's `main` branch impersonate it. Manual runs: **Actions → Deploy to Cloud Run → Run workflow**.

**Temporary link to the full Kafka/Spark stack (Cloudflare quick tunnel).** For a live interview, run the Docker stack on your machine and expose it without an account:

```sh
winget install --id Cloudflare.cloudflared   # Windows; macOS: brew install cloudflared
cloudflared tunnel --url http://localhost:8501
```

It prints a random `https://….trycloudflare.com` URL that works while the command runs. Anyone with the link can view the dashboard, so close the tunnel (Ctrl+C) when you are done.

## Docker: Kafka + Spark + Delta

Start Docker Desktop with Linux containers. Allow approximately 6 GB of available RAM and several GB of disk. The first build needs network access to pull the images and resolve the Spark Kafka/Delta jars from Maven. The jars are baked into the Spark image at build time, so container start-up and restarts need no Maven access.

On Windows, `./start-distributed.ps1` builds, starts, verifies and captures logs in one command. Run it from normal PowerShell if your agent sandbox cannot access Docker's named pipe.

```sh
docker compose up --build -d
docker compose logs -f spark
python scripts/verify_distributed.py
```

Open http://localhost:8501. In external mode, UI injection controls are disabled: the Kafka producer cycles through **60 seconds healthy → 90 seconds degraded → 90 seconds recovery**. Allow the Spark startup and initial batches to finish; `/health` returns 503 until telemetry arrives.

### Verified distributed run

![Dashboard in Kafka / Spark / Delta mode during a cdn-b / us-east incident](docs/dashboard-distributed.png)

From empty volumes, `docker compose up --build -d` followed by `python scripts/verify_distributed.py` passed:

| Check | Result |
|---|---|
| Kafka topic `playback` | 3 partitions; Spark offset backlog 0 |
| Delta commits | bronze 42 · silver 41 · gold 11 transaction-log entries |
| Live dashboard | 55–59 events/s; all 6 CDN/region groups; not stale |
| Incident | Alert fired at 7.7% rebuffer on `cdn-b / us-east` and resolved at 1.3%, 126 s later |
| Restart | Recreated the Spark container; it resumed from Delta checkpoints and kept publishing gold windows |

Evidence: [docs/distributed-evidence.json](docs/distributed-evidence.json) (snapshots of the alert firing and resolving, Kafka metadata, `/metrics`) and [docs/compose-runtime.log](docs/compose-runtime.log).

**Measured latency.** End to end from event time to the dashboard is 35–55 s. The chained bronze → silver → gold queries use 5-second triggers, and one gold micro-batch (stateful aggregation + Delta MERGE + serving publish) takes 17–20 s when four queries share two Spark cores. The dashboard therefore anchors its 60-second KPIs to the newest processed event time. In distributed mode it flags the pipeline stale after 45 s without a publish (15 s locally). For lower latency, give Spark dedicated cores or executors, merge the silver hop into one query, or shorten triggers.

Spark runs as `local[2]` inside one container. Kafka, Spark and the serving process are separate services; multi-node Spark deployment and high availability are outside this demo's scope.

```sh
docker compose --profile observability up -d
# Prometheus: http://localhost:9090
docker compose stop
```

Stop the standalone Python server first if it occupies port 8501. Named volumes retain Kafka logs, Delta tables/checkpoints and serving data across container restarts. Do not remove them if you need replay continuity. The Spark image uses Spark 3.5.6 and Delta 3.3.2, aligned with the [Delta compatibility matrix](https://docs.delta.io/releases/).

## Tests and repeatable demonstration

```sh
python -m unittest discover -s tests -v
python -m streamscope.cli demo --db data/scenario.db --output data/demo.json
```

The accelerated scenario processes 14,400 events: 60 seconds healthy, 70 seconds degraded, 110 seconds recovery. `docs/demo-evidence.json` records an executed scenario. Reusing a scenario database replays the same deterministic IDs; choose a new filename for a new independent run.

See [validation status](docs/VALIDATION.md) for what was actually executed. Source code and configuration presence are not proof of successful external integration.

## Batch / dbt

```sh
python -m venv .venv
# Windows: .venv\Scripts\activate
# macOS/Linux: source .venv/bin/activate
pip install -e '.[batch]'
python -m streamscope.cli export
cd dbt
dbt build --profiles-dir .
```

`daily_qoe` reports weighted rebuffer ratio, error rate, startup time and bitrate. Set `QOE_GOLD_CSV` and `QOE_DUCKDB_PATH` to absolute paths to override defaults. To run an automated export/dbt batch every five minutes from the repo root:

```sh
python -m pipelines.batch_loop --interval 300
```

For the distributed demo, export its serving projection first:

```sh
docker compose exec dashboard python -m streamscope.cli export --output /data/gold.csv
docker compose cp dashboard:/data/gold.csv data/gold.csv
```

The local serving snapshot is a convenience for this small demo. A production batch job should read Delta gold directly and reconcile completeness before warehouse loading.

## Optional Snowflake

Install `pip install -e '.[snowflake]'`. Set `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, `SNOWFLAKE_PASSWORD`, `SNOWFLAKE_WAREHOUSE`, `SNOWFLAKE_DATABASE`, `SNOWFLAKE_SCHEMA` in your environment, then:

```sh
python -m streamscope.cli export
python -m pipelines.load_snowflake --input data/gold.csv
```

The loader creates `QOE_GOLD` if missing, stages a CSV snapshot, and merges on window/stream/region/CDN. Repeated snapshots overwrite matching aggregates. It uses existing compute, which may incur charges; no cloud resources are provisioned automatically. Use your organization's supported authentication method for production, and do not commit secrets. The dbt project targets local DuckDB; a Snowflake dbt target is not supplied.

`warehouse/reporting.sql` supplies the Snowflake daily reporting view and duplicate-key audit. The dashboard reads the local serving projection; Snowflake is a historical reporting sink, not a prerequisite for live alerts.

## Terraform and CI

`infra/` provisions one local Docker demo container and persistent volume on port 8502. It is a small, no-cloud IaC example, not an AWS deployment.

```sh
terraform -chdir=infra init
terraform -chdir=infra plan
terraform -chdir=infra apply
```

The GitHub Actions workflow runs unit tests, a scenario, dbt build/tests, Compose validation, a Docker image build, and Terraform validation. It builds an image but does not publish it; deployment is the separate **Deploy to Cloud Run** workflow, which runs after this one passes on `main`.

A separate **Distributed acceptance** workflow can be launched manually in GitHub Actions. It boots Kafka/Spark/Delta, waits for a real alert and recovery, checks Delta transaction commits and Kafka topic metadata, then uploads evidence and container logs. Locally, the same check is `python scripts/verify_distributed.py` after Compose starts.

### Live observability

`/metrics` exposes `streamscope_playback_events_per_second` (recent accepted observations divided by 60), `streamscope_event_age_seconds` (age of the latest accepted source event), rebuffer ratios, staleness and firing-alert count. In distributed mode it also exposes per-query Spark input rate and batch duration, plus `streamscope_spark_kafka_offset_backlog` when Kafka progress provides latest/end offsets. Event age is a freshness measure, not broker lag; the backlog metric uses partition offsets. The dashboard footer shows throughput and event age.

## Trade-offs and delivery semantics

Kafka makes partitions, offsets, retention and replay visible in a local demo; Kinesis would simplify AWS-managed operations but add cloud coupling and cost. A single Kafka broker has no high availability. Spark checkpoints and native Delta streaming writes support restart recovery; `foreachBatch` is at-least-once, so gold and serving writes overwrite full aggregates using stable window keys. A failed SQLite projection causes the batch to retry after Delta has committed, converging on replay; the two stores are not one atomic transaction. The 120-second watermark bounds Spark state but can discard older events; bounded dedup does not promise permanent uniqueness after state eviction. The local engine keeps permanent event-ID uniqueness and rejects events older than its prior batch watermark, so it is not a byte-for-byte Spark emulator. The gold `MERGE` carries a literal lower bound on `window_start` from each micro-batch, so Delta skips older files and merge cost tracks the batch rather than the full gold history. Ten-second windows favor a quick demo over compute efficiency. SQLite, local disks and a single driver keep cost low but limit throughput and availability. For production use object storage, a replicated serving database, partition-aware load testing, authenticated services, retention jobs and monitored recovery procedures. See [Spark's documented watermark and foreachBatch semantics](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html).

## Project map

```text
streamscope/              generator, local engine, API, dashboard
pipelines/               Kafka producer, Spark job, dbt loop, Snowflake loader
dbt/                     historical models and data tests
observability/           Prometheus scrape configuration and alert rules
infra/                   Terraform local Docker deployment
tests/                   behavioral pipeline tests
docs/                    architecture (static + animated), data and controls, runbook, demo, validation evidence
.github/workflows/       CI validation and image build
```

Read the [three-minute demo script](docs/DEMO.md) and [incident runbook](docs/RUNBOOK.md) before presenting.

## Credits

The animated architecture diagram follows the style of [animdiagram](https://github.com/praveenvijayan/animdiagram) (MIT, © 2026 Praveen Vijayan). Its motion was compiled from [docs/architecture-animated.spec.json](docs/architecture-animated.spec.json) with that project's `timeline.py` and checked with its `check.py`.
