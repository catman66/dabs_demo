import importlib.util
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock, patch


def _load_sample_zones_module():
    module_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "dabs_demo_etl"
        / "transformations"
        / "sample_zones_dabs_demo.py"
    )

    fake_pipelines = types.ModuleType("pyspark.pipelines")
    fake_pipelines.table = lambda fn: fn

    fake_functions = types.ModuleType("pyspark.sql.functions")
    fake_col = MagicMock(name="col")
    fake_sum = MagicMock(name="sum")
    fake_functions.col = fake_col
    fake_functions.sum = fake_sum

    fake_pyspark = types.ModuleType("pyspark")
    fake_pyspark.pipelines = fake_pipelines

    fake_pyspark_sql = types.ModuleType("pyspark.sql")
    fake_pyspark_sql.functions = fake_functions

    with patch.dict(
        sys.modules,
        {
            "pyspark": fake_pyspark,
            "pyspark.pipelines": fake_pipelines,
            "pyspark.sql": fake_pyspark_sql,
            "pyspark.sql.functions": fake_functions,
        },
    ):
        spec = importlib.util.spec_from_file_location("sample_zones_dabs_demo_under_test", module_path)
        module = importlib.util.module_from_spec(spec)
        assert spec.loader is not None
        spec.loader.exec_module(module)

    return module, fake_col, fake_sum


def test_sample_zones_dabs_demo_groups_and_sums_fares():
    module, col_mock, sum_mock = _load_sample_zones_module()

    spark_mock = MagicMock(name="spark")
    trips_df_mock = MagicMock(name="trips_df")
    grouped_df_mock = MagicMock(name="grouped_df")
    result_df_mock = MagicMock(name="result_df")

    spark_mock.read.table.return_value = trips_df_mock
    trips_df_mock.groupBy.return_value = grouped_df_mock
    grouped_df_mock.agg.return_value = result_df_mock

    pickup_zip_expr = object()
    fare_sum_expr = MagicMock(name="fare_sum_expr")
    total_fare_expr = object()

    col_mock.return_value = pickup_zip_expr
    sum_mock.return_value = fare_sum_expr
    fare_sum_expr.alias.return_value = total_fare_expr

    module.spark = spark_mock

    result = module.sample_zones_dabs_demo()

    spark_mock.read.table.assert_called_once_with("sample_trips_dabs_demo")
    col_mock.assert_called_once_with("pickup_zip")
    trips_df_mock.groupBy.assert_called_once_with(pickup_zip_expr)
    sum_mock.assert_called_once_with("fare_amount")
    fare_sum_expr.alias.assert_called_once_with("total_fare")
    grouped_df_mock.agg.assert_called_once_with(total_fare_expr)
    assert result is result_df_mock
