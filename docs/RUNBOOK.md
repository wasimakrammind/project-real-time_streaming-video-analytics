# Playback degradation runbook

**Trigger:** rolling 60-second rebuffer ratio above 3%, at least 30 samples in a CDN/region. Local evaluation runs every second. Spark serving updates lag event time by roughly 35–55 s on the demo stack, so in distributed mode the 60-second window ends at the newest processed event time, and the dashboard reports stale only after 45 s without a gold publish (15 s locally). Prometheus adds a separate 15-second hold; it does not share the application's hysteresis state.

1. Check `/health`, `/metrics`, and dashboard freshness. A stale pipeline can hide an outage; no data is not evidence of healthy playback. Existing firing incidents remain open when traffic disappears.
2. Compare the affected region/CDN against other delivery paths. Check startup time, bitrate and errors. Inspect stream-level gold and node-level silver data for scope.
3. For Docker, inspect `docker compose logs --tail 100 producer spark dashboard` and Kafka topic availability. Check disk space and the Delta checkpoint directories. Do not delete checkpoints as a first response.
4. For the simulated incident, use Restore delivery in local mode, or wait for the Kafka producer's 90-second impairment phase to finish. Real traffic rerouting requires an actual delivery control plane; this project does not change CDN routing.
5. Confirm the ratio falls below 1.5% with enough fresh samples, and the incident resolves. A healthy source should make `/health` return 200.
6. Preserve raw data and timestamps, document scope, duration and root cause, and compare historical daily reports. For late-event reconciliation, build a separately validated silver/bronze backfill; automated backfill is not included.

## Reliability boundaries

- The demo is single-machine and loopback-published. No authentication or production deployment is included.
- Alerts persist in SQLite. External email, Slack and paging delivery are not configured.
- Prometheus scrapes metrics and evaluates rules; Alertmanager delivery is not configured.
- Delta bronze retains input including invalid payloads. Invalid Spark records go to quarantine; events dropped by watermark/dedup remain in bronze but are not separately quarantined by Spark.
- Local SQLite tables and Delta/Kafka demo volumes have no automatic retention. Long-running demos need a retention policy and disk monitoring.
- EWMA learns healthy windows only and flags z-score >3 after 10 evaluations. Rolling windows overlap, so this is not a calibrated statistical significance test.
- No-data health measures arrival of serving updates, not complete broker lag or end-to-end event-time latency. Add source-offset lag, processing-time histograms and watermark progress monitoring before production.
- The dashboard includes event age and recent accepted-event throughput. Spark metrics additionally report per-query batch duration/input rate and Kafka offset backlog where available. Broker offsets alone do not establish user-visible latency.
- Live KPI lookbacks use gold bucket start times, so the displayed last minute covers approximately 50–60 seconds at a 10-second window boundary; it is not an exact per-event sliding interval.
