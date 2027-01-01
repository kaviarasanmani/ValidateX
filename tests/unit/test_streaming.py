"""Unit tests for ValidateX real-time streaming firewall (validatex.streaming)."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, List

import pytest
from click.testing import CliRunner

import validatex as vx
from validatex.cli.main import cli
from validatex.streaming import DeadLetterRecord, KafkaStreamFirewall, StreamValidator


@pytest.fixture
def trade_contract() -> vx.DataContract:
    return (
        vx.DataContract.create(
            name="crypto_live_trades",
            version="1.0.0",
            team="trading_platform",
            steward="market_data_ops",
            minimum_quality_score=95.0,
        )
        .add_field("trade_id", "string", nullable=False)
        .add_field("symbol", "string", nullable=False)
        .add_field("price", "float", nullable=False)
        .add_field("bid", "float", nullable=False)
        .add_field("ask", "float", nullable=False)
        .add_field("size", "float", nullable=False)
        .add_rule("expect_column_values_to_be_unique", column="trade_id", severity="critical", owner="ingest_team")
        .add_rule(
            "expect_column_values_to_be_in_set",
            column="symbol",
            value_set=["BTC-USD", "ETH-USD", "SOL-USD"],
            severity="critical",
            owner="market_data_ops",
        )
        .add_rule("expect_column_values_to_be_between", column="price", min_value=0.0001, severity="critical")
        .add_rule("expect_column_values_to_be_between", column="size", min_value=0.000001, severity="warning")
        .add_rule(
            "expect_column_pair_values_a_to_be_greater_than_b",
            column_a="ask",
            column_b="bid",
            or_equal=True,
            severity="critical",
            owner="quant_risk",
        )
    )


def _good_trade(idx: int = 1, symbol: str = "BTC-USD") -> Dict[str, Any]:
    return {
        "trade_id": f"t_{idx}",
        "symbol": symbol,
        "price": 65000.0 + idx,
        "bid": 64999.0 + idx,
        "ask": 65001.0 + idx,
        "size": 0.25,
    }


class TestStreamValidator:
    def test_clean_microbatch_fast_path(self, trade_contract, tmp_path: Path):
        store = vx.RunStore(str(tmp_path / "runs.db"))
        validator = StreamValidator(contract=trade_contract, store=store)
        events = [_good_trade(i) for i in range(1, 21)]

        res = validator.validate_batch(events, batch_id="b001")
        assert res.success is True
        assert res.valid_count == 20
        assert res.dead_letter_count == 0
        assert res.pass_rate == 100.0
        assert res.quality_score == 100.0
        assert res.throughput_eps > 0

        stats = validator.stats()
        assert stats["total_batches"] == 1
        assert stats["total_events"] == 20
        assert stats["valid_events"] == 20
        assert stats["dead_letter_events"] == 0
        assert len(store.get_runs(dataset_name="crypto_live_trades")) == 1

    def test_poison_pill_quarantine_and_dlq_routing(self, trade_contract, tmp_path: Path):
        dlq_file = tmp_path / "dlq.jsonl"
        clean_sink: List[Dict[str, Any]] = []
        dlq_sink: List[DeadLetterRecord] = []

        validator = StreamValidator(
            contract=trade_contract,
            dlq_path=dlq_file,
            on_valid=clean_sink.extend,
            on_dead_letter=dlq_sink.extend,
        )

        events = [
            _good_trade(1, "BTC-USD"),
            _good_trade(2, "ETH-USD"),
            # Poison pill 1: crossed order book (bid > ask) + negative price
            {
                "trade_id": "t_bad_1",
                "symbol": "BTC-USD",
                "price": -100.0,
                "bid": 65010.0,
                "ask": 65000.0,
                "size": 0.5,
            },
            # Poison pill 2: unknown symbol + missing size field
            {
                "trade_id": "t_bad_2",
                "symbol": "SCAM-USD",
                "price": 1.0,
                "bid": 0.99,
                "ask": 1.01,
            },
            _good_trade(3, "SOL-USD"),
        ]

        res = validator.validate_batch(events, batch_id="b_mixed")
        assert res.success is False
        assert res.valid_count == 3
        assert res.dead_letter_count == 2
        assert res.pass_rate == 60.0
        assert len(clean_sink) == 3
        assert len(dlq_sink) == 2

        # Check structured error diagnostics & owner attribution
        dlq_by_id = {d.record["trade_id"]: d for d in res.dead_letter_records}
        assert "quant_risk" in dlq_by_id["t_bad_1"].owners
        assert dlq_by_id["t_bad_1"].highest_severity == "critical"
        assert "market_data_ops" in dlq_by_id["t_bad_2"].owners

        # Check JSONL DLQ sink was written properly
        lines = dlq_file.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 2
        parsed = json.loads(lines[0])
        assert parsed["batch_id"] == "b_mixed"
        assert parsed["contract_name"] == "crypto_live_trades"
        assert len(parsed["errors"]) >= 1

    def test_polars_engine_microbatch(self, trade_contract):
        validator = StreamValidator(contract=trade_contract, engine="polars")
        events = [_good_trade(i) for i in range(1, 11)]
        res = validator.validate_batch(events)
        assert res.engine == "polars"
        assert res.success is True
        assert res.valid_count == 10

    def test_validate_single_event_and_consume_generator(self, trade_contract):
        validator = StreamValidator(contract=trade_contract)

        ok, dlq = validator.validate_event(_good_trade(10))
        assert ok is True
        assert dlq is None

        bad = _good_trade(11)
        bad["price"] = -5.0
        ok2, dlq2 = validator.validate_event(bad)
        assert ok2 is False
        assert dlq2 is not None
        assert dlq2.record["trade_id"] == "t_11"

        # Test consume micro-batching
        stream = (_good_trade(i) for i in range(100, 125))
        batches = list(validator.consume(stream, batch_size=10))
        assert len(batches) == 3
        assert [b.total_records for b in batches] == [10, 10, 5]

    def test_suite_based_stream_validator_and_duplicates(self):
        suite = (
            vx.ExpectationSuite("event_suite")
            .add("expect_column_to_not_be_null", column="id", severity="critical")
            .add("expect_column_values_to_be_unique", column="id", severity="critical")
            .add("expect_column_values_to_be_between", column="amount", min_value=0, severity="warning")
        )
        validator = StreamValidator(suite=suite)
        events = [
            {"id": "a", "amount": 10},
            {"id": "b", "amount": 20},
            {"id": "b", "amount": 25},  # duplicate
            {"id": "c", "amount": -1},  # negative
        ]
        res = validator.validate_batch(events)
        assert res.valid_count == 1
        assert res.dead_letter_count == 3


class TestKafkaStreamFirewall:
    def test_process_messages_routes_clean_dlq_and_malformed_json(self, trade_contract):
        class FakeMsg:
            def __init__(self, value: Any):
                self.value = value

        class FakeProducer:
            def __init__(self):
                self.sent: List[tuple] = []
                self.flushed = False

            def send(self, topic: str, value: Any):
                self.sent.append((topic, value))

            def flush(self):
                self.flushed = True

        class FakeConsumer:
            def __init__(self, batches):
                self._batches = list(batches)

            def poll(self, timeout_ms: int = 500, max_records: int = 100):
                if not self._batches:
                    return {}
                return {"tp0": self._batches.pop(0)}

        good_bytes = json.dumps(_good_trade(1)).encode("utf-8")
        bad_trade = _good_trade(2)
        bad_trade["price"] = -10.0
        bad_bytes = json.dumps(bad_trade).encode("utf-8")
        corrupt_bytes = b"{not valid json!!"

        producer = FakeProducer()
        consumer = FakeConsumer([[FakeMsg(good_bytes), FakeMsg(bad_bytes), FakeMsg(corrupt_bytes)]])
        validator = StreamValidator(contract=trade_contract)

        firewall = KafkaStreamFirewall(
            validator=validator,
            input_topic="raw.trades",
            clean_topic="clean.trades",
            dlq_topic="dlq.trades",
            consumer=consumer,
            producer=producer,
        )

        results = firewall.run(batch_size=10, max_batches=1)
        assert len(results) == 1
        assert results[0].valid_count == 1
        assert results[0].dead_letter_count == 2
        assert producer.flushed is True

        clean_msgs = [v for t, v in producer.sent if t == "clean.trades"]
        dlq_msgs = [v for t, v in producer.sent if t == "dlq.trades"]
        assert len(clean_msgs) == 1
        assert len(dlq_msgs) == 2
        assert any(m["errors"][0]["rule"] == "stream.json_decode" for m in dlq_msgs)


class TestStreamCLI:
    def test_cli_stream_command(self, trade_contract, tmp_path: Path):
        contract_file = tmp_path / "contract.yaml"
        trade_contract.save(contract_file)

        in_file = tmp_path / "events.jsonl"
        clean_file = tmp_path / "clean.jsonl"
        dlq_file = tmp_path / "dlq.jsonl"

        bad = _good_trade(2)
        bad["price"] = -99.0
        in_file.write_text(
            "\n".join([json.dumps(_good_trade(1)), json.dumps(bad), json.dumps(_good_trade(3))]) + "\n",
            encoding="utf-8",
        )

        runner = CliRunner()
        result = runner.invoke(
            cli,
            [
                "stream",
                "--contract",
                str(contract_file),
                "--input",
                str(in_file),
                "--clean",
                str(clean_file),
                "--dlq",
                str(dlq_file),
                "--batch-size",
                "10",
            ],
        )
        assert result.exit_code == 0, result.output
        assert len(clean_file.read_text(encoding="utf-8").strip().splitlines()) == 2
        assert len(dlq_file.read_text(encoding="utf-8").strip().splitlines()) == 1
