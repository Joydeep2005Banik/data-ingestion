

#Workflow:
#External Sources -> API Collectors / Scrapers -> Raw Data Acquisition -> JSON Normalization -> Message Serialization -> Kafka Streaming Topic



from __future__ import annotations

import importlib.util
import logging
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

from kafka_stream import KafkaStreamer
from normalization.normalise import normalize_event
from serialization import serialize_message


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
LOGGER = logging.getLogger("ontology-ingestion")

BASE_DIR = Path(__file__).resolve().parent
COLLECTOR_DIR = BASE_DIR / "collector-modules"
PIPELINE_VERSION = "1.0.0"

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "ontology.intelligence.ingestion.v1")
RAW_TOPIC = os.getenv("KAFKA_RAW_TOPIC", "ontology.intelligence.raw.v1")


def _load_collectors() -> list[tuple[str, Callable[[], list[dict]]]]:
    collectors: list[tuple[str, Callable[[], list[dict]]]] = []

    for file_path in sorted(COLLECTOR_DIR.glob("*.py")):
        module_name = file_path.stem
        spec = importlib.util.spec_from_file_location(module_name, file_path)
        if not spec or not spec.loader:
            continue

        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)

        collect_fn = getattr(module, "collect", None)
        if callable(collect_fn):
            collectors.append((module_name, collect_fn))

    return collectors


def _acquire_raw(raw_record: dict, collector_module: str) -> dict:
    return {
        "ingest_id": f"{collector_module}-{datetime.now(timezone.utc).timestamp()}",
        "pipeline_version": PIPELINE_VERSION,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
        "collector_module": collector_module,
        **raw_record,
    }


def run_once() -> int:
    streamer = KafkaStreamer(bootstrap_servers=BOOTSTRAP_SERVERS)
    total_messages = 0

    for collector_module, collect_fn in _load_collectors():
        try:
            raw_records = collect_fn()
        except Exception as exc:
            LOGGER.exception("Collector failed [%s]: %s", collector_module, exc)
            continue

        LOGGER.info("Collector %s acquired %s records", collector_module, len(raw_records))

        for raw in raw_records:
            # Stage 1: Raw Data Acquisition
            raw_envelope = _acquire_raw(raw, collector_module)

            # Optional stream of raw acquisition layer for replay/debug.
            raw_key = f"{raw_envelope.get('domain', 'unknown')}:{raw_envelope.get('source', 'unknown')}"
            streamer.send(RAW_TOPIC, raw_key, raw_envelope)

            # Stage 2: JSON Normalization
            normalized = normalize_event(raw_envelope)

            # Stage 3: Message Serialization
            _ = serialize_message(normalized)

            # Stage 4: Kafka Streaming Topic
            event_key = f"{normalized.get('domain', 'unknown')}:{normalized.get('source', 'unknown')}"
            streamer.send(TOPIC, event_key, normalized)
            total_messages += 1

    streamer.flush()
    LOGGER.info("Pipeline run complete. Normalized messages sent: %s", total_messages)
    return total_messages


if __name__ == "__main__":
    run_once()