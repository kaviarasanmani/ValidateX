"""
Validator — orchestrates expectation suite execution against a dataset.

The :func:`validate` convenience function is the primary public entry point.
"""

from __future__ import annotations

import time
from typing import Any, Optional

from validatex.core.exceptions import ValidateXEngineError
from validatex.core.result import ValidationResult
from validatex.core.suite import ExpectationSuite

SUPPORTED_ENGINES = {"pandas", "spark", "polars", "sql"}


def detect_engine(data: Any, sql_engine: Optional[Any] = None) -> str:
    """Infer the ValidateX execution engine from *data* (and optional *sql_engine*).

    Returns ``"sql"``, ``"polars"``, ``"spark"``, or ``"pandas"`` (default fallback).
    """
    if sql_engine is not None:
        return "sql"
    if isinstance(data, tuple) and len(data) == 2:
        return "sql"
    mod = getattr(type(data), "__module__", "") or ""
    if mod.startswith("polars"):
        return "polars"
    if mod.startswith("pyspark"):
        return "spark"
    if mod.startswith("pandas"):
        return "pandas"
    return "pandas"


def _detect_total_columns(data: Any, engine: str) -> Optional[int]:
    """Best-effort detection of total dataset columns for coverage reporting."""
    try:
        if engine in ("pandas", "polars", "spark") and hasattr(data, "columns"):
            return len(data.columns)
        if engine == "sql" and isinstance(data, tuple) and len(data) == 2:
            from sqlalchemy import text
            from validatex.core.utils import format_sql_from_clause

            sql_eng, query_or_table = data
            from_clause = format_sql_from_clause(query_or_table)
            with sql_eng.connect() as conn:
                res = conn.execute(text(f"SELECT * FROM {from_clause} LIMIT 1"))
                return len(list(res.keys()))
    except Exception:
        return None
    return None


class Validator:
    """
    Runs an :class:`ExpectationSuite` against a dataset.

    Parameters
    ----------
    suite : ExpectationSuite
        The suite of expectations to evaluate.
    engine : str
        ``"pandas"``, ``"spark"``, ``"polars"``, or ``"sql"``.
    sql_engine : Any, optional
        SQLAlchemy engine instance when ``engine="sql"`` and *data* is a table or query string.
    """

    def __init__(self, suite: ExpectationSuite, engine: str = "auto", sql_engine: Optional[Any] = None):
        self.suite = suite
        norm_engine = engine.lower().strip()
        if norm_engine == "pyspark":
            norm_engine = "spark"
        if norm_engine != "auto" and norm_engine not in SUPPORTED_ENGINES:
            raise ValidateXEngineError(
                f"Unsupported engine '{engine}'. Supported engines: {', '.join(sorted(SUPPORTED_ENGINES))}, auto."
            )
        self.engine = norm_engine
        self.sql_engine = sql_engine

    def run(
        self,
        data: Any,
        data_source: Optional[str] = None,
        sql_engine: Optional[Any] = None,
        run_name: Optional[str] = None,
        dataset_name: Optional[str] = None,
        store: Optional[Any] = None,
        alert_policy: Optional[Any] = None,
    ) -> ValidationResult:
        """
        Execute every expectation in the suite against *data*.

        Parameters
        ----------
        data : pd.DataFrame | pl.DataFrame | pyspark.sql.DataFrame | tuple | str
            The dataset to validate.
        data_source : str, optional
            A label describing where the data came from.
        sql_engine : Any, optional
            SQLAlchemy engine instance when ``engine="sql"``.
        run_name : str, optional
            A label for this execution (e.g. ``"daily_customer_validation"``), stored with the run.
        dataset_name : str, optional
            Logical dataset identifier used to group history (defaults to *data_source*, then the suite name).
        store : RunStore | str | bool, optional
            Record the run for historical monitoring: a ``RunStore``, a SQLite path, or ``True`` for the default
            ``./.validatex/runs.db``. Recording also captures the row count and schema.
        alert_policy : AlertPolicy, optional
            Evaluate threshold-based alerts after the run; triggered alerts are returned in ``result.alerts``.

        Returns
        -------
        ValidationResult
        """
        effective_sql_engine = sql_engine or self.sql_engine
        effective_engine = (
            detect_engine(data, sql_engine=effective_sql_engine) if self.engine == "auto" else self.engine
        )
        target_data = data
        if effective_engine == "sql":
            if isinstance(data, tuple) and len(data) == 2:
                target_data = data
            elif effective_sql_engine is not None:
                target_data = (effective_sql_engine, data)
            else:
                raise ValidateXEngineError(
                    "SQL validation requires either a (sql_engine, table_or_query) tuple as 'data' "
                    "or passing 'sql_engine=<SQLAlchemy Engine>'."
                )

        total_cols = _detect_total_columns(target_data, effective_engine)

        result = ValidationResult(
            suite_name=self.suite.name,
            data_source=data_source,
            engine=effective_engine,
            total_columns=total_cols,
            suite_meta={
                "version": getattr(self.suite, "version", "1.0.0"),
                "owner": getattr(self.suite, "owner", None),
                **(self.suite.meta or {}),
            },
        )

        start = time.perf_counter()
        for expectation in self.suite:
            exp_result = expectation.validate(target_data, engine=effective_engine)
            result.results.append(exp_result)
        result.run_duration_seconds = time.perf_counter() - start
        result.compute_statistics()

        from validatex.observability.recorder import record_run

        record_run(
            result,
            target_data,
            effective_engine,
            run_name=run_name,
            dataset_name=dataset_name,
            store=store,
            alert_policy=alert_policy,
        )
        return result


def validate(
    data: Any,
    suite: ExpectationSuite,
    engine: str = "auto",
    data_source: Optional[str] = None,
    sql_engine: Optional[Any] = None,
    run_name: Optional[str] = None,
    dataset_name: Optional[str] = None,
    store: Optional[Any] = None,
    alert_policy: Optional[Any] = None,
) -> ValidationResult:
    """
    Convenience function to validate *data* against a *suite*.

    Parameters
    ----------
    data : pd.DataFrame | pl.DataFrame | pyspark.sql.DataFrame | tuple | str
    suite : ExpectationSuite
    engine : str
        ``"pandas"``, ``"spark"``, ``"polars"``, or ``"sql"``.
    data_source : str, optional
    sql_engine : Any, optional
        SQLAlchemy engine connection when ``engine="sql"``.
    run_name : str, optional
        Label for this execution, stored with the run history.
    dataset_name : str, optional
        Logical dataset identifier used to group history.
    store : RunStore | str | bool, optional
        Record this run for historical monitoring (``True`` = ``./.validatex/runs.db``).
    alert_policy : AlertPolicy, optional
        Evaluate threshold-based alerts; results land in ``result.alerts``.

    Returns
    -------
    ValidationResult

    Examples
    --------
    >>> result = vx.validate(df, suite, run_name="daily_customer_validation", store=True)
    >>> print(result.quality_score)
    """
    return Validator(suite, engine=engine, sql_engine=sql_engine).run(
        data,
        data_source=data_source,
        sql_engine=sql_engine,
        run_name=run_name,
        dataset_name=dataset_name,
        store=store,
        alert_policy=alert_policy,
    )
