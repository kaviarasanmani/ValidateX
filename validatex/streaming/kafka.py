"""Kafka / Redpanda streaming firewall powered by ValidateX StreamValidator.

Consumes JSON events from an input topic, validates micro-batches against a
ValidateX DataContract or ExpectationSuite, routes clean events to ``clean_topic``,
and publishes quarantined events with structured violation metadata to ``dlq_topic``.
"""

from __future__ import annotations

import json
import time
from typing import Any, Dict, List, Optional

from validatex.streaming.validator import DeadLetterRecord, StreamBatchResult, StreamValidator


class KafkaStreamFirewall:
    """Kafka / Redpanda Data Contract Firewall with Dead-Letter Queue routing.

    Requires ``kafka-python`` (or ``kafka-python-ng``) when connecting to a live broker,
    or accepts custom ``consumer`` / ``producer`` instances for testing and custom clients.
    """

    def __init__(
        self,
        validator: StreamValidator,
        input_topic: str,
        clean_topic: str,
        dlq_topic: str,
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "validatex-firewall",
        consumer: Optional[Any] = None,
        producer: Optional[Any] = None,
    ):
        self.validator = validator
        self.input_topic = input_topic
        self.clean_topic = clean_topic
        self.dlq_topic = dlq_topic
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self._consumer = consumer
        self._producer = producer

    def _ensure_clients(self) -> None:
        if self._consumer is not None and self._producer is not None:
            return
        try:
            from kafka import KafkaConsumer, KafkaProducer
        except ImportError as exc:
            raise ImportError(
                "KafkaStreamFirewall requires 'kafka-python' (or 'kafka-python-ng'). "
                "Install it via: pip install 'validatex[streaming]' or pip install kafka-python-ng"
            ) from exc

        if self._consumer is None:
            self._consumer = KafkaConsumer(
                self.input_topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset="latest",
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
        if self._producer is None:
            self._producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
            )

    def _publish(self, result: StreamBatchResult) -> None:
        assert self._producer is not None
        for rec in result.valid_records:
            self._producer.send(self.clean_topic, value=rec)
        for dlq in result.dead_letter_records:
            self._producer.send(self.dlq_topic, value=dlq.to_dict())
        if hasattr(self._producer, "flush"):
            self._producer.flush()

    def process_messages(
        self,
        raw_messages: List[Any],
        batch_id: Optional[str] = None,
    ) -> StreamBatchResult:
        """Decode raw Kafka message values, validate as a micro-batch, and route to clean/DLQ topics."""
        self._ensure_clients()
        decoded: List[Dict[str, Any]] = []
        malformed_dlq: List[DeadLetterRecord] = []
        bid = batch_id or f"kafka_{int(time.time() * 1000)}"

        for msg in raw_messages:
            val = getattr(msg, "value", msg)
            if isinstance(val, (bytes, bytearray)):
                try:
                    val = json.loads(val.decode("utf-8"))
                except Exception as exc:
                    malformed_dlq.append(
                        DeadLetterRecord(
                            record={"raw": repr(val[:200])},
                            errors=[
                                {
                                    "rule": "stream.json_decode",
                                    "column": None,
                                    "severity": "critical",
                                    "owner": "unassigned",
                                    "reason": f"Malformed JSON payload: {exc}",
                                }
                            ],
                            batch_id=bid,
                            source=self.input_topic,
                        )
                    )
                    continue
            if isinstance(val, dict):
                decoded.append(val)
            else:
                malformed_dlq.append(
                    DeadLetterRecord(
                        record={"raw": val},
                        errors=[
                            {
                                "rule": "stream.object_expected",
                                "column": None,
                                "severity": "critical",
                                "owner": "unassigned",
                                "reason": f"Expected JSON object event, got {type(val).__name__}",
                            }
                        ],
                        batch_id=bid,
                        source=self.input_topic,
                    )
                )

        batch_res = self.validator.validate_batch(decoded, batch_id=bid)
        if malformed_dlq:
            batch_res.dead_letter_records.extend(malformed_dlq)
            batch_res.total_records += len(malformed_dlq)
        self._publish(batch_res)
        return batch_res

    def run(
        self,
        batch_size: int = 100,
        poll_timeout_ms: int = 500,
        max_batches: Optional[int] = None,
    ) -> List[StreamBatchResult]:
        """Continuously poll *input_topic*, validate micro-batches, and route clean vs. DLQ."""
        self._ensure_clients()
        assert self._consumer is not None
        results: List[StreamBatchResult] = []
        buffer: List[Any] = []
        emitted = 0

        while max_batches is None or emitted < max_batches:
            records_by_tp = self._consumer.poll(timeout_ms=poll_timeout_ms, max_records=batch_size)
            for msgs in records_by_tp.values():
                buffer.extend(msgs)
            if buffer and (len(buffer) >= batch_size or not records_by_tp):
                res = self.process_messages(buffer)
                results.append(res)
                buffer = []
                emitted += 1
            elif not records_by_tp and max_batches is not None:
                break
        return results
