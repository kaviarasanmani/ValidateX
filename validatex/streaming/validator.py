"""Real-time streaming & micro-batch Data Contract validator with Dead-Letter Queue (DLQ) routing.

Evaluates continuous event streams against a ValidateX :class:`DataContract` or
:class:`ExpectationSuite`, splitting each micro-batch into clean records and
structured :class:`DeadLetterRecord` objects tagged with exact rule violations,
severity, and owning team.
"""

from __future__ import annotations

import json
import math
import re
import time
import uuid
from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from pathlib import Path
from typing import (
    Any,
    Callable,
    Deque,
    Dict,
    Iterable,
    Iterator,
    List,
    Optional,
    Sequence,
    Tuple,
    Union,
)

import pandas as pd

from validatex.contracts.model import DataContract, canonical_type
from validatex.contracts.validator import ContractResult, _coerce_contract, validate_contract
from validatex.core.expectation import get_expectation_class
from validatex.core.result import ValidationResult
from validatex.core.suite import ExpectationSuite
from validatex.core.validator import validate

# ---------------------------------------------------------------------------
# Data models
# ---------------------------------------------------------------------------


@dataclass
class DeadLetterRecord:
    """A single quarantined event with structured violation diagnostics."""

    record: Dict[str, Any]
    errors: List[Dict[str, Any]]
    batch_id: str
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    contract_name: Optional[str] = None
    contract_version: Optional[str] = None
    source: Optional[str] = None

    @property
    def owners(self) -> List[str]:
        """Unique owning teams responsible for the violations on this event."""
        seen = []
        for err in self.errors:
            owner = err.get("owner") or "unassigned"
            if owner not in seen:
                seen.append(owner)
        return seen

    @property
    def highest_severity(self) -> str:
        order = {"critical": 3, "warning": 2, "info": 1}
        best = "info"
        for err in self.errors:
            sev = str(err.get("severity", "warning")).lower()
            if order.get(sev, 0) > order.get(best, 0):
                best = sev
        return best

    def to_dict(self) -> Dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "timestamp": self.timestamp,
            "source": self.source,
            "contract_name": self.contract_name,
            "contract_version": self.contract_version,
            "highest_severity": self.highest_severity,
            "owners": self.owners,
            "errors": self.errors,
            "record": self.record,
        }

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), default=str)


@dataclass
class StreamBatchResult:
    """Outcome of validating a single streaming micro-batch."""

    batch_id: str
    total_records: int
    valid_records: List[Dict[str, Any]]
    dead_letter_records: List[DeadLetterRecord]
    quality_score: float
    duration_seconds: float
    engine: str
    timestamp: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    contract_result: Optional[ContractResult] = None
    validation_result: Optional[ValidationResult] = None

    @property
    def valid_count(self) -> int:
        return len(self.valid_records)

    @property
    def dead_letter_count(self) -> int:
        return len(self.dead_letter_records)

    @property
    def pass_rate(self) -> float:
        if self.total_records == 0:
            return 100.0
        return round((self.valid_count / self.total_records) * 100.0, 2)

    @property
    def throughput_eps(self) -> float:
        """Processing throughput in events per second."""
        if self.duration_seconds <= 0:
            return float(self.total_records)
        return round(self.total_records / self.duration_seconds, 1)

    @property
    def success(self) -> bool:
        return self.dead_letter_count == 0

    def failures_by_owner(self) -> Dict[str, int]:
        counts: Dict[str, int] = {}
        for dlq in self.dead_letter_records:
            for err in dlq.errors:
                owner = str(err.get("owner") or "unassigned")
                counts[owner] = counts.get(owner, 0) + 1
        return counts

    def to_dict(self) -> Dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "timestamp": self.timestamp,
            "engine": self.engine,
            "total_records": self.total_records,
            "valid_count": self.valid_count,
            "dead_letter_count": self.dead_letter_count,
            "pass_rate": self.pass_rate,
            "quality_score": self.quality_score,
            "duration_seconds": round(self.duration_seconds, 6),
            "throughput_eps": self.throughput_eps,
            "failures_by_owner": self.failures_by_owner(),
        }

    def summary(self) -> str:
        status = "CLEAN" if self.success else f"QUARANTINED ({self.dead_letter_count} DLQ)"
        return (
            f"[Batch {self.batch_id}] {status} | "
            f"valid={self.valid_count}/{self.total_records} ({self.pass_rate}%) | "
            f"score={self.quality_score:.1f}/100 | "
            f"{self.throughput_eps:.0f} events/s"
        )


# ---------------------------------------------------------------------------
# Row-level helpers for exact DLQ attribution
# ---------------------------------------------------------------------------


def _is_null(value: Any) -> bool:
    if value is None:
        return True
    if isinstance(value, float) and math.isnan(value):
        return True
    try:
        return bool(pd.isna(value))
    except Exception:
        return False


def _value_matches_logical_type(value: Any, expected_type: str) -> bool:
    if _is_null(value):
        return True
    canon = canonical_type(expected_type) or "any"
    if canon == "any":
        return True
    if canon == "boolean":
        return isinstance(value, bool)
    if canon == "integer":
        if isinstance(value, bool):
            return False
        if isinstance(value, int):
            return True
        if isinstance(value, float) and not math.isnan(value) and value.is_integer():
            return True
        return False
    if canon == "float":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if canon == "string":
        return isinstance(value, str)
    if canon == "date":
        if isinstance(value, (date, datetime)):
            return True
        if isinstance(value, str):
            try:
                from dateutil.parser import isoparse

                isoparse(value)
                return True
            except Exception:
                return False
        return False
    if canon == "timestamp":
        if isinstance(value, datetime):
            return True
        if isinstance(value, str):
            try:
                from dateutil.parser import isoparse

                isoparse(value)
                return True
            except Exception:
                return False
        return False
    return True


def _check_row_expectation(
    exp_type: str,
    column: Optional[str],
    kwargs: Dict[str, Any],
    row: Dict[str, Any],
    duplicate_values: Optional[set] = None,
) -> Optional[str]:
    """Return a human-readable violation reason if *row* violates the expectation, else None."""
    if exp_type == "expect_column_to_exist":
        if column and column not in row:
            return f"Missing required column '{column}'"
        return None

    if exp_type == "expect_column_to_not_be_null":
        if column and (column not in row or _is_null(row.get(column))):
            return f"Column '{column}' is null"
        return None

    if exp_type == "expect_column_values_to_be_unique":
        if column and duplicate_values is not None:
            val = row.get(column)
            if not _is_null(val) and val in duplicate_values:
                return f"Duplicate value {val!r} in unique column '{column}'"
        return None

    if exp_type == "expect_column_values_to_be_between":
        if not column or column not in row:
            return None
        val = row.get(column)
        if _is_null(val):
            return None
        try:
            num = float(val) if val is not None else float("nan")
        except (TypeError, ValueError):
            return f"Non-numeric value {val!r} in range-checked column '{column}'"
        min_v = kwargs.get("min_value")
        max_v = kwargs.get("max_value")
        strict_min = bool(kwargs.get("strict_min", False))
        strict_max = bool(kwargs.get("strict_max", False))
        if min_v is not None and (num <= float(min_v) if strict_min else num < float(min_v)):
            return f"Value {val!r} < min_value {min_v} in '{column}'"
        if max_v is not None and (num >= float(max_v) if strict_max else num > float(max_v)):
            return f"Value {val!r} > max_value {max_v} in '{column}'"
        return None

    if exp_type == "expect_column_values_to_be_in_set":
        if not column or column not in row:
            return None
        val = row.get(column)
        if _is_null(val):
            return None
        allowed = kwargs.get("value_set") or kwargs.get("allowed_set") or []
        if val not in allowed:
            return f"Value {val!r} not in allowed set {list(allowed)[:10]} for '{column}'"
        return None

    if exp_type == "expect_column_values_to_not_be_in_set":
        if not column or column not in row:
            return None
        val = row.get(column)
        if _is_null(val):
            return None
        forbidden = kwargs.get("value_set") or kwargs.get("forbidden_set") or []
        if val in forbidden:
            return f"Value {val!r} is in forbidden set for '{column}'"
        return None

    if exp_type == "expect_column_values_to_match_regex":
        if not column or column not in row:
            return None
        val = row.get(column)
        if _is_null(val):
            return None
        pattern = kwargs.get("regex", "")
        if not re.search(pattern, str(val)):
            return f"Value {val!r} does not match regex {pattern!r} in '{column}'"
        return None

    if exp_type == "expect_column_value_lengths_to_be_between":
        if not column or column not in row:
            return None
        val = row.get(column)
        if _is_null(val):
            return None
        length = len(str(val))
        min_v = kwargs.get("min_value")
        max_v = kwargs.get("max_value")
        if min_v is not None and length < int(min_v):
            return f"Length {length} < {min_v} in '{column}'"
        if max_v is not None and length > int(max_v):
            return f"Length {length} > {max_v} in '{column}'"
        return None

    if exp_type == "expect_column_pair_values_a_to_be_greater_than_b":
        col_a = kwargs.get("column_a") or kwargs.get("column_A") or column
        col_b = kwargs.get("column_b") or kwargs.get("column_B")
        or_equal = bool(kwargs.get("or_equal", False))
        if col_a and col_b and col_a in row and col_b in row:
            va: Any = row.get(col_a)
            vb: Any = row.get(col_b)
            if not _is_null(va) and not _is_null(vb):
                try:
                    ok = (va >= vb) if or_equal else (va > vb)
                    if not ok:
                        op = ">=" if or_equal else ">"
                        return f"Expected '{col_a}' ({va!r}) {op} '{col_b}' ({vb!r})"
                except TypeError:
                    return f"Incomparable values in pair '{col_a}' ({va!r}) and '{col_b}' ({vb!r})"
        return None

    if exp_type == "expect_column_pair_values_to_be_equal":
        col_a = kwargs.get("column_a") or kwargs.get("column_A") or column
        col_b = kwargs.get("column_b") or kwargs.get("column_B")
        if col_a and col_b and col_a in row and col_b in row:
            eq_a: Any = row.get(col_a)
            eq_b: Any = row.get(col_b)
            if not _is_null(eq_a) and not _is_null(eq_b) and eq_a != eq_b:
                return f"Expected '{col_a}' ({eq_a!r}) == '{col_b}' ({eq_b!r})"
        return None

    # Generic fallback: evaluate single-row DataFrame using the registered ValidateX expectation
    try:
        exp_cls = get_expectation_class(exp_type)
        init_kwargs = dict(kwargs)
        if column is not None:
            init_kwargs["column"] = column
        exp = exp_cls(**init_kwargs)
        single_df = pd.DataFrame([row])
        res = exp.validate(single_df, engine="pandas")
        if not res.success:
            return res.exception_info or f"Failed {exp_type} on '{column or '*'}' (observed={res.observed_value!r})"
    except Exception:
        return None
    return None


# ---------------------------------------------------------------------------
# StreamValidator
# ---------------------------------------------------------------------------


class StreamValidator:
    """Real-time micro-batch & event-level validator with Dead-Letter Queue routing.

    Parameters
    ----------
    contract : DataContract | dict | str | Path, optional
        A ValidateX DataContract (preferred for schema + business rules + ownership).
    suite : ExpectationSuite, optional
        Alternatively, validate using an :class:`ExpectationSuite`.
    engine : str
        ``"pandas"`` or ``"polars"`` (defaults to ``"pandas"`` for low micro-batch overhead;
        use ``"polars"`` for large micro-batches).
    dataset_name : str, optional
        Logical stream/topic name recorded in :class:`RunStore`.
    store : RunStore | str | bool, optional
        Persist every micro-batch validation run to historical observability.
    alert_policy : AlertPolicy, optional
        Evaluate threshold/anomaly alerts on every micro-batch.
    dlq_path : str | Path, optional
        If provided, quarantined :class:`DeadLetterRecord` entries are appended as JSONL.
    on_valid : Callable[[List[Dict[str, Any]]], None], optional
        Callback invoked with the clean records from each micro-batch.
    on_dead_letter : Callable[[List[DeadLetterRecord]], None], optional
        Callback invoked with quarantined records from each micro-batch.
    quarantine_severities : Sequence[str]
        Severities that trigger row quarantine (default: ``("critical", "warning", "info")``).
    window_size : int
        Number of recent micro-batches tracked for sliding-window live stats.
    """

    def __init__(
        self,
        contract: Optional[Any] = None,
        suite: Optional[ExpectationSuite] = None,
        engine: str = "pandas",
        dataset_name: Optional[str] = None,
        store: Any = None,
        alert_policy: Any = None,
        dlq_path: Optional[Union[str, Path]] = None,
        on_valid: Optional[Callable[[List[Dict[str, Any]]], None]] = None,
        on_dead_letter: Optional[Callable[[List[DeadLetterRecord]], None]] = None,
        quarantine_severities: Sequence[str] = ("critical", "warning", "info"),
        window_size: int = 50,
    ):
        if contract is None and suite is None:
            raise ValueError("StreamValidator requires either 'contract' or 'suite'.")
        if contract is not None and suite is not None:
            raise ValueError("Pass either 'contract' or 'suite', not both.")

        self.contract: Optional[DataContract] = (
            _coerce_contract(contract).ensure_valid() if contract is not None else None
        )
        self.suite: Optional[ExpectationSuite] = suite
        norm_engine = engine.lower().strip()
        if norm_engine not in ("pandas", "polars", "auto"):
            raise ValueError(f"StreamValidator supports engine='pandas' or 'polars' (got {engine!r}).")
        self.engine = "pandas" if norm_engine == "auto" else norm_engine
        self.dataset_name = (
            dataset_name
            or (self.contract.name if self.contract is not None else None)
            or (self.suite.name if self.suite is not None else "stream")
        )
        self.store = store
        self.alert_policy = alert_policy
        self.dlq_path = Path(dlq_path) if dlq_path is not None else None
        self.on_valid = on_valid
        self.on_dead_letter = on_dead_letter
        self.quarantine_severities = {s.lower() for s in quarantine_severities}

        # Sliding-window live observability metrics
        self._window: Deque[StreamBatchResult] = deque(maxlen=max(1, window_size))
        self._total_batches = 0
        self._total_events = 0
        self._valid_events = 0
        self._dead_letter_events = 0
        self._violation_counter: Counter = Counter()
        self._owner_counter: Counter = Counter()

    def _build_frame(self, records: Sequence[Dict[str, Any]]) -> Any:
        if self.engine == "polars":
            import polars as pl

            return pl.DataFrame(list(records), strict=False)
        return pd.DataFrame(list(records))

    def _quarantine_rows(
        self,
        records: Sequence[Dict[str, Any]],
        failing_results: Sequence[Any],
        batch_id: str,
    ) -> Tuple[List[Dict[str, Any]], List[DeadLetterRecord]]:
        """Split *records* into clean events and structured DeadLetterRecords."""
        row_errors: List[List[Dict[str, Any]]] = [[] for _ in range(len(records))]
        default_owner = self.contract.owner.team if self.contract is not None else None

        # 1. Contract schema checks per row (missing fields, nullability, canonical types, strict_schema)
        if self.contract is not None:
            declared_names = {f.name for f in self.contract.schema}
            for idx, row in enumerate(records):
                for field_def in self.contract.schema:
                    present = field_def.name in row
                    if not present:
                        row_errors[idx].append(
                            {
                                "rule": "schema.exists",
                                "column": field_def.name,
                                "severity": "critical",
                                "owner": default_owner or "unassigned",
                                "reason": f"Missing required schema field '{field_def.name}'",
                            }
                        )
                        continue
                    val = row.get(field_def.name)
                    if not field_def.nullable and _is_null(val):
                        row_errors[idx].append(
                            {
                                "rule": "schema.not_null",
                                "column": field_def.name,
                                "severity": "critical",
                                "owner": default_owner or "unassigned",
                                "reason": f"Non-nullable field '{field_def.name}' is null",
                            }
                        )
                    elif not _value_matches_logical_type(val, field_def.type):
                        row_errors[idx].append(
                            {
                                "rule": "schema.type",
                                "column": field_def.name,
                                "severity": "critical",
                                "owner": default_owner or "unassigned",
                                "reason": (
                                    f"Field '{field_def.name}' value {val!r} ({type(val).__name__}) "
                                    f"incompatible with expected type '{field_def.type}'"
                                ),
                            }
                        )
                if self.contract.strict_schema:
                    extra = sorted(k for k in row.keys() if k not in declared_names)
                    if extra:
                        row_errors[idx].append(
                            {
                                "rule": "schema.strict",
                                "column": None,
                                "severity": "critical",
                                "owner": default_owner or "unassigned",
                                "reason": f"Undeclared extra field(s) in strict schema mode: {extra}",
                            }
                        )

        # 2. Failing business / suite expectations
        rule_specs: List[Tuple[str, Optional[str], Dict[str, Any], str, str]] = []
        if self.contract is not None:
            failing_types_cols = {(r.expectation_type, r.column) for r in failing_results}
            for rule in self.contract.quality_rules:
                if (rule.expectation, rule.column) in failing_types_cols:
                    rule_specs.append(
                        (
                            rule.expectation,
                            rule.column,
                            dict(rule.kwargs or {}),
                            rule.severity,
                            rule.owner or default_owner or "unassigned",
                        )
                    )
        elif self.suite is not None:
            failing_types_cols = {(r.expectation_type, r.column) for r in failing_results}
            for exp in self.suite:
                if (exp.expectation_type, exp.column) in failing_types_cols:
                    rule_specs.append(
                        (
                            exp.expectation_type,
                            exp.column,
                            dict(exp.kwargs or {}),
                            str(getattr(exp, "severity", None) or (exp.meta or {}).get("severity") or "warning"),
                            str((exp.meta or {}).get("owner") or "unassigned"),
                        )
                    )

        # Precompute duplicate sets for any failing uniqueness rule
        dup_cache: Dict[str, set] = {}
        for exp_type, col, _, _, _ in rule_specs:
            if exp_type == "expect_column_values_to_be_unique" and col and col not in dup_cache:
                counts: Counter = Counter()
                for row in records:
                    val = row.get(col)
                    if not _is_null(val):
                        try:
                            counts[val] += 1
                        except TypeError:
                            pass
                dup_cache[col] = {k for k, v in counts.items() if v > 1}

        for exp_type, col, rkwargs, severity, owner in rule_specs:
            if severity.lower() not in self.quarantine_severities:
                continue
            dup_set = dup_cache.get(col) if col else None
            for idx, row in enumerate(records):
                reason = _check_row_expectation(exp_type, col, rkwargs, row, duplicate_values=dup_set)
                if reason is not None:
                    row_errors[idx].append(
                        {
                            "rule": exp_type,
                            "column": col,
                            "severity": severity,
                            "owner": owner,
                            "reason": reason,
                        }
                    )

        valid_records: List[Dict[str, Any]] = []
        dlq_records: List[DeadLetterRecord] = []
        contract_name = self.contract.name if self.contract is not None else None
        contract_version = self.contract.version if self.contract is not None else None

        for idx, row in enumerate(records):
            errs = [
                e for e in row_errors[idx] if str(e.get("severity", "critical")).lower() in self.quarantine_severities
            ]
            if errs:
                dlq_records.append(
                    DeadLetterRecord(
                        record=dict(row),
                        errors=errs,
                        batch_id=batch_id,
                        contract_name=contract_name,
                        contract_version=contract_version,
                        source=self.dataset_name,
                    )
                )
            else:
                valid_records.append(dict(row))

        return valid_records, dlq_records

    def validate_batch(
        self,
        records: Sequence[Dict[str, Any]],
        batch_id: Optional[str] = None,
    ) -> StreamBatchResult:
        """Validate a micro-batch of event dicts, routing valid vs. quarantined DLQ records."""
        bid = batch_id or uuid.uuid4().hex[:10]
        start = time.perf_counter()

        if not records:
            batch_res = StreamBatchResult(
                batch_id=bid,
                total_records=0,
                valid_records=[],
                dead_letter_records=[],
                quality_score=100.0,
                duration_seconds=time.perf_counter() - start,
                engine=self.engine,
            )
            return batch_res

        frame = self._build_frame(records)
        contract_res: Optional[ContractResult] = None
        val_res: ValidationResult

        if self.contract is not None:
            contract_res = validate_contract(
                frame,
                self.contract,
                engine=self.engine,
                run_name=f"stream_batch_{bid}",
                dataset_name=self.dataset_name,
                store=self.store,
                alert_policy=self.alert_policy,
            )
            val_res = contract_res.validation
            failing = [r for r in val_res.results if not r.success]
            quality_score = contract_res.quality_score
        else:
            assert self.suite is not None
            val_res = validate(
                frame,
                self.suite,
                engine=self.engine,
                run_name=f"stream_batch_{bid}",
                dataset_name=self.dataset_name,
                store=self.store,
                alert_policy=self.alert_policy,
            )
            failing = [r for r in val_res.results if not r.success]
            quality_score = val_res.quality_score

        # Fast path: 100% clean micro-batch — zero row-by-row overhead
        if not failing:
            valid_records = [dict(r) for r in records]
            dlq_records: List[DeadLetterRecord] = []
        else:
            valid_records, dlq_records = self._quarantine_rows(records, failing, bid)

        duration = time.perf_counter() - start
        batch_res = StreamBatchResult(
            batch_id=bid,
            total_records=len(records),
            valid_records=valid_records,
            dead_letter_records=dlq_records,
            quality_score=quality_score,
            duration_seconds=duration,
            engine=self.engine,
            contract_result=contract_res,
            validation_result=val_res,
        )

        # Update rolling stats
        self._window.append(batch_res)
        self._total_batches += 1
        self._total_events += len(records)
        self._valid_events += len(valid_records)
        self._dead_letter_events += len(dlq_records)
        for dlq in dlq_records:
            for err in dlq.errors:
                self._violation_counter[(err.get("rule"), err.get("column"))] += 1
                self._owner_counter[err.get("owner") or "unassigned"] += 1

        # Persist DLQ JSONL if configured
        if self.dlq_path is not None and dlq_records:
            self.dlq_path.parent.mkdir(parents=True, exist_ok=True)
            with self.dlq_path.open("a", encoding="utf-8") as fh:
                for dlq in dlq_records:
                    fh.write(dlq.to_json() + "\n")

        # Dispatch callbacks
        if self.on_valid is not None and valid_records:
            self.on_valid(valid_records)
        if self.on_dead_letter is not None and dlq_records:
            self.on_dead_letter(dlq_records)

        return batch_res

    def validate_event(
        self,
        record: Dict[str, Any],
        batch_id: Optional[str] = None,
    ) -> Tuple[bool, Optional[DeadLetterRecord]]:
        """Validate a single event dict; returns ``(is_valid, dead_letter_record_or_none)``."""
        res = self.validate_batch([record], batch_id=batch_id)
        if res.dead_letter_records:
            return False, res.dead_letter_records[0]
        return True, None

    def consume(
        self,
        events: Iterable[Dict[str, Any]],
        batch_size: int = 100,
        flush_interval_seconds: Optional[float] = None,
        max_batches: Optional[int] = None,
    ) -> Iterator[StreamBatchResult]:
        """Buffer an event stream into micro-batches, validate each batch, and yield results."""
        buffer: List[Dict[str, Any]] = []
        last_flush = time.monotonic()
        emitted = 0

        for event in events:
            buffer.append(event)
            now = time.monotonic()
            size_ready = len(buffer) >= batch_size
            time_ready = flush_interval_seconds is not None and (now - last_flush) >= flush_interval_seconds
            if size_ready or time_ready:
                yield self.validate_batch(buffer)
                buffer = []
                last_flush = now
                emitted += 1
                if max_batches is not None and emitted >= max_batches:
                    return

        if buffer and (max_batches is None or emitted < max_batches):
            yield self.validate_batch(buffer)

    def stats(self) -> Dict[str, Any]:
        """Return live cumulative and sliding-window streaming quality statistics."""
        win = list(self._window)
        rolling_score = round(sum(b.quality_score for b in win) / len(win), 2) if win else 100.0
        rolling_eps = round(sum(b.throughput_eps for b in win) / len(win), 1) if win else 0.0
        overall_pass_rate = (
            round((self._valid_events / self._total_events) * 100.0, 2) if self._total_events > 0 else 100.0
        )
        return {
            "dataset_name": self.dataset_name,
            "engine": self.engine,
            "total_batches": self._total_batches,
            "total_events": self._total_events,
            "valid_events": self._valid_events,
            "dead_letter_events": self._dead_letter_events,
            "overall_pass_rate": overall_pass_rate,
            "rolling_quality_score": rolling_score,
            "rolling_throughput_eps": rolling_eps,
            "top_violations": [
                {"rule": rule, "column": col, "count": cnt}
                for (rule, col), cnt in self._violation_counter.most_common(10)
            ],
            "violations_by_owner": dict(self._owner_counter),
        }
