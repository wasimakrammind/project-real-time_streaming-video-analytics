# Execution status

Validation is recorded honestly: local simulation evidence is not evidence that Kafka or Spark ran.

| Check | Status |
|---|---|
| Core pipeline and HTTP behavioral tests | Passed (14 cases) |
| Deterministic 14,400-event scenario | Passed: alert fired, anomaly detected, recovered |
| Live dashboard in Chrome | Verified: telemetry, incident injection, resolved incident visible |
| Terraform initialization and validation | Passed; no resources applied |
| Docker Compose configuration | Passed static validation |
| Spark/Kafka image tags | Registry manifests confirmed available |
| JavaScript syntax / Python compilation | Passed |
| dbt/DuckDB build | Passed: 2 models + 7 data tests; dbt-core 1.9.10, adapter 1.9.6, DuckDB 1.2.2 |
| Automated batch launcher (`--once`) | Passed; daily model reconciles 14,400 samples across 6 CDN/region rows |
| Kafka → Spark → Delta runtime | Blocked: local Docker engine unavailable |
| Snowflake | Implemented; not executed without account credentials |
| GitHub Actions | Workflows supplied; not yet run on a remote repository |

## Docker blocker observed on this machine

- `docker info` cannot connect to `dockerDesktopLinuxEngine` (named pipe absent).
- `docker desktop start` reports missing `SOFTWARE\Docker Inc.\Docker Desktop` registry entry.
- `wsl --status` reports `Wsl/E_ACCESSDENIED` in this execution environment.
- Launching the installed Docker Desktop executable did not make the engine available.
- A subsequent attached launch changed the Docker API result to **permission denied** on the engine named pipe. This sandbox cannot access that pipe; the permission API cannot represent that Windows path. Engine health is therefore not established from this session.

After the host engine runs, execute `docker compose up --build -d` and `python scripts/verify_distributed.py`. The script writes `docs/distributed-evidence.json` only after checking Kafka metadata, Delta commits, Spark progress metrics, and an actual firing/resolved incident cycle. Do not substitute the local demo evidence for that file.

On Windows, run `./start-distributed.ps1` from normal PowerShell in this folder. It executes both steps and saves container logs to `docs/compose-runtime.log`. This must run outside the restricted Codex shell on this host.

The optional manual GitHub Actions workflow provides the same test on an Ubuntu runner if local Docker cannot be accessed. Publishing the project and triggering that workflow have not been performed.

## Batch installation

The initial unconstrained dbt dependency resolution hit Windows' path-length limit in a newer dependency. The project now pins dbt-core 1.9.10, dbt-duckdb 1.9.6 and DuckDB 1.2.2; that set installed and built successfully on this machine. Initial package installation requires network access; subsequent local builds require no cloud credentials.

Executed evidence: `dbt-run-results.json` and `daily-qoe-sample.csv` in this directory.
