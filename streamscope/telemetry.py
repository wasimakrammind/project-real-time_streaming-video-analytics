"""Shared telemetry contract and repeatable synthetic CDN incident scenarios."""
import math
import random
import uuid
from datetime import datetime, timezone

REGIONS = ("us-east", "us-west", "eu-west")
CDNS = ("cdn-a", "cdn-b")
STREAMS = ("live-sports", "evening-news", "on-demand")


def validate(event):
    if not isinstance(event, dict):
        raise ValueError("event must be an object")
    for name in ("event_id", "session_id", "stream", "region", "cdn", "cdn_node"):
        if not isinstance(event.get(name), str) or not event[name] or len(event[name]) > 128:
            raise ValueError(f"invalid {name}")
    if type(event.get("schema_version")) is not int or event["schema_version"] != 1:
        raise ValueError("unsupported schema_version")
    for name, maximum in (("event_time", 1e11), ("startup_ms", 120000),
                          ("bitrate_kbps", 100000), ("play_ms", 60000),
                          ("rebuffer_ms", 60000), ("cdn_latency_ms", 120000)):
        value = event.get(name)
        if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value) or not 0 <= value <= maximum:
            raise ValueError(f"invalid {name}")
    if event["play_ms"] <= 0 or event["rebuffer_ms"] > event["play_ms"]:
        raise ValueError("invalid playback duration")
    if type(event.get("error")) is not bool:
        raise ValueError("error must be boolean")
    return event


class Generator:
    def __init__(self, seed=42):
        self.rng = random.Random(seed)

    def event(self, now, incident=False):
        r = self.rng
        region, cdn = r.choice(REGIONS), r.choice(CDNS)
        impaired = incident and region == "us-east" and cdn == "cdn-b"
        play = 10000
        return dict(schema_version=1, event_id=str(uuid.UUID(int=r.getrandbits(128))),
                    session_id=f"viewer-{r.randrange(1000)}", event_time=now,
                    stream=r.choice(STREAMS), region=region, cdn=cdn,
                    cdn_node=f"{cdn}-{region}-{r.randrange(3)}",
                    startup_ms=round(r.uniform(2500, 6000) if impaired else r.uniform(300, 1100), 2),
                    bitrate_kbps=round(r.uniform(400, 1500) if impaired else r.uniform(3500, 6500), 2),
                    play_ms=play, rebuffer_ms=round(play * r.uniform(.08, .18) if impaired else play * r.uniform(.001, .012), 2),
                    cdn_latency_ms=round(r.uniform(350, 900) if impaired else r.uniform(20, 90), 2),
                    error=r.random() < (.12 if impaired else .002))


def utc(epoch):
    return datetime.fromtimestamp(epoch, timezone.utc).isoformat()
