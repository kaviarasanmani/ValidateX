"""Unit tests for v1.3.1 DX, auto-engine detection, contract loading, and RunStore ergonomics."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import polars as pl
import pytest
import sqlalchemy as sa

import validatex as vx


class TestAutoEngineDetection:
    def test_detect_engine_pandas_polars_sql(self):
        pdf = pd.DataFrame({"a": [1, 2]})
        pldf = pl.DataFrame({"a": [1, 2]})
        sql_eng = sa.create_engine("sqlite:///:memory:")

        assert vx.detect_engine(pdf) == "pandas"
        assert vx.detect_engine(pldf) == "polars"
        assert vx.detect_engine((sql_eng, "my_table")) == "sql"
        assert vx.detect_engine("my_table", sql_engine=sql_eng) == "sql"

    def test_detect_engine_spark_like_object(self):
        SparkLike = type("DataFrame", (), {"__module__": "pyspark.sql.dataframe"})
        assert vx.detect_engine(SparkLike()) == "spark"

    def test_validate_auto_detects_polars(self):
        df = pl.DataFrame({"id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]})
        suite = (
            vx.ExpectationSuite("auto_polars")
            .add("expect_column_to_not_be_null", column="id")
            .add("expect_column_values_to_be_between", column="amount", min_value=0.0, max_value=100.0)
        )
        result = vx.validate(df, suite)
        assert result.engine == "polars"
        assert result.success is True
        assert result.quality_score == 100.0

    def test_validate_auto_detects_pandas(self):
        df = pd.DataFrame({"id": [1, 2, 3], "amount": [10.0, 20.0, 30.0]})
        suite = vx.ExpectationSuite("auto_pandas").add("expect_column_to_not_be_null", column="id")
        result = vx.validate(df, suite)
        assert result.engine == "pandas"
        assert result.success is True

    def test_validate_auto_detects_sql(self):
        eng = sa.create_engine("sqlite:///:memory:")
        pd.DataFrame({"id": [1, 2, 3]}).to_sql("items", eng, index=False)
        suite = vx.ExpectationSuite("auto_sql").add("expect_column_to_not_be_null", column="id")
        result = vx.validate("items", suite, sql_engine=eng)
        assert result.engine == "sql"
        assert result.success is True

    def test_validate_contract_auto_detects_polars(self):
        contract = (
            vx.DataContract.create(name="orders", version="1.0.0", team="data_eng")
            .add_field("order_id", "integer", nullable=False)
            .add_field("amount", "float", nullable=False)
            .add_rule("expect_column_values_to_be_unique", column="order_id", severity="critical")
            .add_rule("expect_column_values_to_be_between", column="amount", min_value=0.0, severity="warning")
        )
        df = pl.DataFrame({"order_id": [1, 2, 3], "amount": [12.5, 99.0, 4.25]})
        res = vx.validate_contract(df, contract)
        assert res.validation.engine == "polars"
        assert res.success is True
        assert res.contract_passed is True
        assert res.quality_score == 100.0

    def test_check_freshness_auto_detects_polars_and_aliases(self):
        now = datetime.now(timezone.utc)
        df = pl.DataFrame({"updated_at": [now - timedelta(hours=2), now - timedelta(hours=1)]})
        freshness = vx.check_freshness(df, column="updated_at", max_age="24h")
        assert freshness.fresh is True
        assert freshness.is_fresh is True
        assert freshness.age_hours is not None
        assert 0.5 <= freshness.age_hours <= 1.5


class TestDataContractYamlAndRunStoreErgonomics:
    def test_from_yaml_accepts_file_path_str_and_path_and_raw_string(self, tmp_path: Path):
        contract = (
            vx.DataContract.create(name="customers", version="1.0.0", team="crm")
            .add_field("customer_id", "integer", nullable=False)
            .add_rule("expect_column_values_to_be_unique", column="customer_id", severity="critical")
        )
        yaml_file = tmp_path / "customers.yaml"
        contract.save(yaml_file)

        # Load via str path
        from_str_path = vx.DataContract.from_yaml(str(yaml_file))
        assert from_str_path.name == "customers"
        assert from_str_path.version == "1.0.0"

        # Load via Path object
        from_path_obj = vx.DataContract.from_yaml(yaml_file)
        assert from_path_obj.name == "customers"

        # Load via raw YAML string
        from_raw_text = vx.DataContract.from_yaml(contract.to_yaml())
        assert from_raw_text.name == "customers"

    def test_run_store_log_run_accepts_contract_result(self, tmp_path: Path):
        store = vx.RunStore(str(tmp_path / "runs.db"))
        contract = (
            vx.DataContract.create(name="payments", version="1.0.0", team="finance", minimum_quality_score=95.0)
            .add_field("payment_id", "integer", nullable=False)
            .add_rule("expect_column_values_to_be_unique", column="payment_id", severity="critical")
        )
        df = pl.DataFrame({"payment_id": [101, 102, 103]})
        contract_res = vx.validate_contract(df, contract)

        run_id = store.log_run(contract_res, run_name="daily_payments")
        assert run_id > 0

        stored = store.get_run(run_id)
        assert stored is not None
        assert stored["dataset_name"] == "payments"
        assert stored["contract_name"] == "payments"
        assert stored["contract_version"] == "1.0.0"
        assert stored["engine"] == "polars"
        assert stored["quality_score"] == 100.0

    def test_volume_anomaly_is_anomaly_alias(self, tmp_path: Path):
        store = vx.RunStore(str(tmp_path / "vol.db"))
        suite = vx.ExpectationSuite("vol_suite").add("expect_column_to_not_be_null", column="x")
        for count in [100, 102, 99, 101, 100]:
            vx.validate(pl.DataFrame({"x": list(range(count))}), suite, dataset_name="events", store=store)

        anomaly = vx.detect_volume_anomaly(store, "events", current_row_count=5)
        assert anomaly.anomaly is True
        assert anomaly.is_anomaly is True
        assert bool(anomaly) is True

    def test_html_report_embeds_dynamic_version(self, tmp_path: Path):
        df = pd.DataFrame({"x": [1, 2, 3]})
        suite = vx.ExpectationSuite("ver_suite").add("expect_column_to_not_be_null", column="x")
        res = vx.validate(df, suite)
        report_path = tmp_path / "report.html"
        res.to_html(str(report_path))
        content = report_path.read_text(encoding="utf-8")
        assert f"ValidateX v{vx.__version__}" in content

    def test_py_typed_marker_exists(self):
        pkg_dir = Path(vx.__file__).resolve().parent
        assert (pkg_dir / "py.typed").is_file()
