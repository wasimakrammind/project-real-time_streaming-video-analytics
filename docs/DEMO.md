# Three-minute interview demonstration

1. Start `python -m streamscope.cli serve` and open localhost:8501. Explain that this mode is a local simulation, and show the architecture diagram for the separate Kafka/Spark/Delta execution path.
2. Let healthy traffic run for 15 seconds. Point to regions, CDNs, startup latency, bitrate and the weighted rebuffer ratio. Each synthetic event represents a 10-second playback observation; startup time is a synthetic observation, not a unique-session metric.
3. Click **Inject CDN incident**. Only `us-east / cdn-b` degrades. The 60-second ratio rises above 3%, the incident fires, and the per-pair anomaly signal appears after its warm-up.
4. Explain diagnosis: compare regions/CDNs, inspect error rate and bitrate, then examine node-level silver records. The dashboard aggregates by CDN/region; gold additionally retains stream.
5. Click **Restore delivery**. Recovery is not instantaneous: old bad samples must age out. The alert resolves below 1.5%, avoiding threshold flapping.
6. Show `docs/demo-evidence.json`, the test suite and the dbt daily model. Explain restart/replay and late data using the README trade-offs paragraph.

For a recording, use your OS recording tool and capture this walkthrough. No screen recording is bundled; the live demo and repeatable simulation are provided.

Suggested project description: “I built a simulated video QoE platform with a runnable local demo and a Kafka/Spark/Delta integration path. It aggregates event-time playback metrics, isolates CDN/region incidents, and produces historical dbt reports. I tested duplicate handling, late-data policy, weighted metrics and alert recovery. The anomaly component is an explainable statistical detector, not a validated predictive model.”
