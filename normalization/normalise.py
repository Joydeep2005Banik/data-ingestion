"""Normalization stage for heterogeneous records -> unified JSON schema."""

from __future__ import annotations

from datetime import datetime, timezone
from uuid import uuid4


def _derive_entities(source: str, domain: str, payload: dict) -> list[str]:
    if source == "worldbank":
        return ["India"]
    if source == "openmeteo":
        return ["India", "Climate"]
    if source == "gdelt":
        return ["India", "Global Politics"]
    if source == "hn_algolia":
        return ["Technology", payload.get("author", "unknown")]
    if source == "un_news_rss":
        return ["Society", "UN"]
    return [domain]


def normalize_event(raw_envelope: dict) -> dict:
    """Convert a raw envelope into a canonical event for Kafka streaming."""
    source = raw_envelope.get("source", "unknown")
    domain = raw_envelope.get("domain", "unknown")
    observed_at = raw_envelope.get("observed_at")
    payload = raw_envelope.get("payload", {})

    return {
        "event_id": uuid4().hex,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "observed_at": observed_at,
        "source": source,
        "domain": domain,
        "source_type": raw_envelope.get("source_type", "unknown"),
        "external_id": raw_envelope.get("external_id"),
        "entities": _derive_entities(source, domain, payload),
        "content": payload,
        "provenance": {
            "pipeline_stage": "json_normalization",
            "collector_module": raw_envelope.get("collector_module"),
        },
    }