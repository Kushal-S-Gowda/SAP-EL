"""Kafka consumer for stock_events plus a retry worker for investigations.

This process never participates in Spark checkpointing. If Ollama is down,
events remain stored and investigations stay PENDING or FAILED.
"""

from __future__ import annotations

import json
import logging
import sys
import threading
import time
from pathlib import Path

from kafka import KafkaConsumer

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import config
from agent.llm import LLMUnavailable
from agent.orchestrator import InvestigationAgent
from agent.store import (
    claim_pending,
    enqueue_investigation,
    load_event_metrics,
    mark_completed,
    mark_failed,
)
from database.db import apply_schema

logger = logging.getLogger("rtsed.agent.consumer")


def process_claimed(agent: InvestigationAgent, claimed: dict) -> None:
    investigation_id = claimed["investigation_id"]
    try:
        event = load_event_metrics(claimed.get("event_id"), claimed)
        result = agent.investigate(event)
        mark_completed(investigation_id, result)
        logger.info(
            "Completed investigation %s for %s %s",
            investigation_id,
            event.get("symbol"),
            event.get("event_type"),
        )
    except LLMUnavailable as error:
        logger.warning("Investigation %s waiting on LLM: %s", investigation_id, error)
        mark_failed(investigation_id, str(error))
    except Exception as error:
        logger.exception("Investigation %s failed", investigation_id)
        mark_failed(investigation_id, str(error))


def _worker_loop(agent: InvestigationAgent, stop_event: threading.Event) -> None:
    """Process queued investigations on a background thread so Kafka polling never stalls."""
    while not stop_event.is_set():
        try:
            claimed_rows = claim_pending(limit=2)
            if not claimed_rows:
                stop_event.wait(2.0)
                continue
            for claimed in claimed_rows:
                if stop_event.is_set():
                    break
                process_claimed(agent, claimed)
        except Exception:
            logger.exception("Investigation worker loop failed")
            stop_event.wait(2.0)


def main() -> None:
    logging.basicConfig(
        level=config.LOG_LEVEL,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    apply_schema()
    agent = InvestigationAgent()
    resolved_model = agent.llm.resolve_model()
    logger.info(
        "Stock event explanation agent consuming %s as group %s (LLM=%s %s)",
        config.STOCK_EVENTS_TOPIC,
        config.AGENT_CONSUMER_GROUP,
        config.AI_PROVIDER,
        resolved_model,
    )
    if not agent.llm.is_available():
        logger.warning(
            "Ollama is not reachable at %s. Events will still be queued; "
            "investigations remain PENDING/FAILED until the model is available.",
            config.OLLAMA_BASE_URL,
        )

    stop_event = threading.Event()
    worker = threading.Thread(
        target=_worker_loop,
        args=(agent, stop_event),
        name="rtsed-investigation-worker",
        daemon=True,
    )
    worker.start()

    consumer = KafkaConsumer(
        config.STOCK_EVENTS_TOPIC,
        bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS,
        group_id=config.AGENT_CONSUMER_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        key_deserializer=lambda raw: raw.decode("utf-8") if raw else None,
        consumer_timeout_ms=1000,
    )

    try:
        while True:
            try:
                polled_any = False
                for message in consumer:
                    polled_any = True
                    event = message.value
                    if not isinstance(event, dict):
                        logger.warning("Skipping non-JSON event payload")
                        consumer.commit()
                        continue
                    try:
                        enqueue_investigation(event)
                        consumer.commit()
                    except Exception:
                        logger.exception(
                            "Could not enqueue investigation; Kafka offset was not committed"
                        )
                if not polled_any:
                    time.sleep(0.5)
            except Exception:
                logger.exception("Kafka poll failed; retrying")
                time.sleep(1.0)
    except KeyboardInterrupt:
        logger.info("Stopped by user")
    finally:
        stop_event.set()
        consumer.close()


if __name__ == "__main__":
    main()
