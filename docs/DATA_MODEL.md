# Telemetry and metric definitions

Each event is one synthetic playback observation. `event_id` is the deduplication key; `session_id` is also the Kafka partition key. Events carry `schema_version=1`, UTC epoch-seconds `event_time`, stream, region, CDN and node identifiers, startup milliseconds, bitrate in kbps, playback and rebuffer milliseconds, CDN latency, and a Boolean error flag.

The generator emits 10,000 playback milliseconds per event. Rebuffer time is modeled as a portion of this observation duration, so the definition is `SUM(rebuffer_ms) / SUM(play_ms)`. A real player contract must distinguish elapsed observation duration from successfully played media duration and adopt one denominator consistently.

Gold has one row per **10-second event-time window × stream × region × CDN**. It stores additive counts and sums, never averages of averages:

| KPI | Formula |
|---|---|
| Rebuffer ratio | sum(rebuffer_ms) / sum(play_ms) |
| Error rate | sum(error flags) / sum(samples) |
| Average startup | sum(startup_ms) / sum(samples) |
| Average bitrate | sum(bitrate_kbps) / sum(samples) |
| Average CDN latency | sum(cdn_latency_ms) / sum(samples) |

Startup is sample-averaged in this synthetic contract, not a session-start-only measurement. Bitrate is observation-averaged, not playback-duration-weighted. Unique viewers, concurrent sessions and percentile startup latency are not computed. The dashboard groups gold across streams by CDN and region; daily reports group by date, CDN and region.

Invalid input is retained in raw/bronze and routed to quarantine. The future-clock tolerance is 30 seconds. Local ingestion checks lateness against the previous ingest batch's maximum event time minus 120 seconds. Spark manages its watermark and bounded event-ID state independently. A production schema registry, compatibility enforcement across versions, event-type-specific contracts and dead-letter replay tooling are future work.

## Store semantics

- Local SQLite commits bronze, quarantine, silver and affected gold rows in one transaction. Replayed event IDs never add to silver or gold again in the same database.
- Spark uses separate checkpointed Delta streams for bronze, silver and quarantine. Its watermark-based dedup state is bounded, so very late repeated IDs may fall outside the retained dedup horizon.
- Gold's foreachBatch merges complete updated aggregates into Delta, then overwrites the matching serving rows. If the second sink fails, Spark retries and repeats the same upserts. The sinks are eventually consistent, not atomically committed together.
- An immutable event ID must identify an immutable event. Corrected payloads need an explicit correction/backfill design; the local engine intentionally ignores a changed payload with an existing ID.
