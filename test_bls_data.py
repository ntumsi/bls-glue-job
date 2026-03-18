"""
Tests for bls_data.py — BLS OES Raw Ingest helpers and main pipeline.

All AWS/Spark/Glue dependencies are mocked so tests run locally.
"""

import os
import sys
import types
import zipfile
import tempfile
from io import BytesIO
from unittest.mock import MagicMock, patch, call

import pandas as pd
import pytest

# ---------------------------------------------------------------------------
# Mock heavy external dependencies before importing bls_data
# ---------------------------------------------------------------------------

# PySpark mocks — use MagicMock so `from pyspark.sql import X` works
mock_pyspark_sql_functions = MagicMock()
mock_pyspark_sql_types = MagicMock()

mock_pyspark_sql = MagicMock()
mock_pyspark_sql.SparkSession = MagicMock()
mock_pyspark_sql.DataFrame = MagicMock()
mock_pyspark_sql.Row = MagicMock()
mock_pyspark_sql.functions = mock_pyspark_sql_functions
mock_pyspark_sql.types = mock_pyspark_sql_types

mock_pyspark = MagicMock()
mock_pyspark.sql = mock_pyspark_sql

# awsglue mock
mock_awsglue_utils = MagicMock()
mock_awsglue_utils.getResolvedOptions = MagicMock()
mock_awsglue = MagicMock()
mock_awsglue.utils = mock_awsglue_utils

# Mock cave_spark so bls_data can import Cave without real Spark
mock_cave_spark = MagicMock()
mock_Cave = MagicMock()
mock_cave_spark.Cave = mock_Cave

# Force-inject mocks into sys.modules (override any existing entries)
sys.modules["pyspark"] = mock_pyspark
sys.modules["pyspark.sql"] = mock_pyspark_sql
sys.modules["pyspark.sql.functions"] = mock_pyspark_sql_functions
sys.modules["pyspark.sql.types"] = mock_pyspark_sql_types
sys.modules["awsglue"] = mock_awsglue
sys.modules["awsglue.utils"] = mock_awsglue_utils
sys.modules["cave_spark"] = mock_cave_spark

import bls_data
from bls_data import (
    build_url,
    extract_xlsx_files,
    normalise_header,
    read_xlsx_to_pandas,
    pandas_to_spark,
    DATASET_REGISTRY,
    BLS_NULL_VALUES,
    COLUMN_RENAMES,
    NUMERIC_COLUMNS,
)


# ---------------------------------------------------------------------------
# build_url tests
# ---------------------------------------------------------------------------

class TestBuildUrl:
    def test_basic_substitution(self):
        url = build_url(
            "https://www.bls.gov",
            "{base}/oes/special-requests/oesm{yy}nat.zip",
            "2024",
        )
        assert url == "https://www.bls.gov/oes/special-requests/oesm24nat.zip"

    def test_uses_last_two_digits(self):
        url = build_url("https://bls.gov", "{base}/data{yy}.csv", "2030")
        assert "30" in url

    def test_year_too_short_raises(self):
        with pytest.raises(ValueError, match="4 digits"):
            build_url("https://bls.gov", "{base}/{yy}", "24")

    def test_three_digit_year_raises(self):
        with pytest.raises(ValueError, match="4 digits"):
            build_url("https://bls.gov", "{base}/{yy}", "202")

    def test_five_digit_year_uses_last_two(self):
        url = build_url("https://bls.gov", "{base}/{yy}.zip", "20245")
        assert "45" in url

    def test_all_registry_templates(self):
        for name, entry in DATASET_REGISTRY.items():
            url = build_url("https://www.bls.gov", entry["url_template"], "2024")
            assert "https://www.bls.gov" in url
            assert "24" in url


# ---------------------------------------------------------------------------
# normalise_header tests
# ---------------------------------------------------------------------------

class TestNormaliseHeader:
    def test_lowercase(self):
        assert normalise_header("OCC_CODE") == "occ_code"

    def test_strip_whitespace(self):
        assert normalise_header("  occ_code  ") == "occ_code"

    def test_spaces_to_underscores(self):
        assert normalise_header("Occ Code") == "occ_code"

    def test_dashes_to_underscores(self):
        assert normalise_header("occ-code") == "occ_code"

    def test_combined_transforms(self):
        assert normalise_header("  Area Title  ") == "area_title"

    def test_empty_string(self):
        assert normalise_header("") == ""

    def test_already_normalised(self):
        assert normalise_header("h_mean") == "h_mean"


# ---------------------------------------------------------------------------
# extract_xlsx_files tests
# ---------------------------------------------------------------------------

class TestExtractXlsxFiles:
    def _make_zip_with_xlsx(self, tmp_dir, filenames):
        """Helper: create a ZIP containing dummy xlsx files."""
        zip_path = os.path.join(tmp_dir, "test.zip")
        with zipfile.ZipFile(zip_path, "w") as zf:
            for name in filenames:
                zf.writestr(name, b"fake xlsx content")
        return zip_path

    def test_extracts_xlsx(self, tmp_path):
        zip_path = self._make_zip_with_xlsx(str(tmp_path), ["data.xlsx"])
        dest = str(tmp_path / "out")
        os.makedirs(dest)
        result = extract_xlsx_files(zip_path, dest, MagicMock())
        assert len(result) == 1
        assert result[0].endswith("data.xlsx")
        assert os.path.exists(result[0])

    def test_ignores_non_xlsx(self, tmp_path):
        zip_path = self._make_zip_with_xlsx(
            str(tmp_path), ["data.xlsx", "readme.txt", "data.csv"]
        )
        dest = str(tmp_path / "out")
        os.makedirs(dest)
        result = extract_xlsx_files(zip_path, dest, MagicMock())
        assert len(result) == 1

    def test_ignores_macosx_entries(self, tmp_path):
        zip_path = self._make_zip_with_xlsx(
            str(tmp_path), ["data.xlsx", "__MACOSX/data.xlsx"]
        )
        dest = str(tmp_path / "out")
        os.makedirs(dest)
        result = extract_xlsx_files(zip_path, dest, MagicMock())
        assert len(result) == 1

    def test_multiple_xlsx(self, tmp_path):
        zip_path = self._make_zip_with_xlsx(
            str(tmp_path), ["file1.xlsx", "sub/file2.xlsx"]
        )
        dest = str(tmp_path / "out")
        os.makedirs(dest)
        result = extract_xlsx_files(zip_path, dest, MagicMock())
        assert len(result) == 2

    def test_empty_zip(self, tmp_path):
        zip_path = os.path.join(str(tmp_path), "empty.zip")
        with zipfile.ZipFile(zip_path, "w") as zf:
            pass
        dest = str(tmp_path / "out")
        os.makedirs(dest)
        result = extract_xlsx_files(zip_path, dest, MagicMock())
        assert result == []

    def test_case_insensitive_extension(self, tmp_path):
        zip_path = self._make_zip_with_xlsx(str(tmp_path), ["DATA.XLSX"])
        dest = str(tmp_path / "out")
        os.makedirs(dest)
        result = extract_xlsx_files(zip_path, dest, MagicMock())
        assert len(result) == 1


# ---------------------------------------------------------------------------
# read_xlsx_to_pandas tests
# ---------------------------------------------------------------------------

class TestReadXlsxToPandas:
    def _make_xlsx(self, tmp_path, filename, sheets):
        """
        Create a real XLSX file using openpyxl.
        sheets: dict of {sheet_name: [[header_row], [data_row], ...]}
        """
        import openpyxl
        wb = openpyxl.Workbook()
        # Remove default sheet
        wb.remove(wb.active)
        for name, rows in sheets.items():
            ws = wb.create_sheet(title=name)
            for row in rows:
                ws.append(row)
        path = os.path.join(str(tmp_path), filename)
        wb.save(path)
        return path

    def test_basic_read(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Sheet1": [
                ["OCC_CODE", "OCC_TITLE", "A_MEAN"],
                ["11-1011", "Chief Executives", "100000"],
                ["11-1021", "General Managers", "90000"],
            ]
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert result is not None
        assert len(result) == 2
        assert "occ_code" in result.columns
        assert "occ_title" in result.columns
        assert "_dataset" in result.columns
        assert result["_dataset"].iloc[0] == "national"

    def test_suppression_values_become_null(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Sheet1": [
                ["OCC_CODE", "A_MEAN"],
                ["11-1011", "**"],
                ["11-1021", "#"],
                ["11-1031", "50000"],
            ]
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert result is not None
        assert pd.isna(result["a_mean"].iloc[0])
        assert pd.isna(result["a_mean"].iloc[1])
        assert result["a_mean"].iloc[2] == 50000.0

    def test_numeric_columns_cast_to_numeric(self, tmp_path):
        # Use a suppressed value alongside real values to force float64 (NaN requires float)
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Sheet1": [
                ["OCC_CODE", "H_MEAN", "A_MEAN"],
                ["11-1011", "48.5", "100000"],
                ["11-1021", "**", "**"],
            ]
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert result["h_mean"].dtype == "float64"
        assert result["a_mean"].dtype == "float64"
        assert result["h_mean"].iloc[0] == 48.5
        assert pd.isna(result["h_mean"].iloc[1])
        assert result["a_mean"].iloc[0] == 100000.0
        assert pd.isna(result["a_mean"].iloc[1])

    def test_column_rename_alias(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Sheet1": [
                ["PRIM_STATE", "OCC_CODE"],
                ["CA", "11-1011"],
            ]
        })
        result = read_xlsx_to_pandas(xlsx_path, "state", MagicMock())
        # PRIM_STATE should be renamed to "area"
        assert "area" in result.columns

    def test_source_file_column(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "data.xlsx", {
            "MySheet": [
                ["OCC_CODE"],
                ["11-1011"],
            ]
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert result["_source_file"].iloc[0] == "data.xlsx:MySheet"

    def test_empty_sheet_skipped(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Empty": [["Header"]],  # only header, no data
            "HasData": [
                ["OCC_CODE"],
                ["11-1011"],
            ],
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert result is not None
        assert len(result) == 1

    def test_all_empty_sheets_returns_none(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Empty1": [["Header"]],
            "Empty2": [["Header"]],
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert result is None

    def test_multiple_sheets_combined(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Sheet1": [
                ["OCC_CODE"],
                ["11-1011"],
            ],
            "Sheet2": [
                ["OCC_CODE"],
                ["13-2011"],
            ],
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert len(result) == 2

    def test_group_renamed_to_o_group(self, tmp_path):
        xlsx_path = self._make_xlsx(tmp_path, "test.xlsx", {
            "Sheet1": [
                ["GROUP", "OCC_CODE"],
                ["major", "11-1011"],
            ]
        })
        result = read_xlsx_to_pandas(xlsx_path, "national", MagicMock())
        assert "o_group" in result.columns


# ---------------------------------------------------------------------------
# pandas_to_spark tests
# ---------------------------------------------------------------------------

class TestPandasToSpark:
    def test_adds_ingested_at_column(self):
        pdf = pd.DataFrame({"occ_code": ["11-1011"], "a_mean": [100000.0]})
        mock_spark = MagicMock()
        mock_sdf = MagicMock()
        mock_spark.createDataFrame.return_value = mock_sdf
        mock_sdf.withColumn.return_value = mock_sdf

        result = pandas_to_spark(pdf, mock_spark)
        mock_sdf.withColumn.assert_called_once()
        # First arg to withColumn should be "_ingested_at"
        assert mock_sdf.withColumn.call_args[0][0] == "_ingested_at"

    def test_numeric_columns_coerced(self):
        pdf = pd.DataFrame({
            "occ_code": ["11-1011"],
            "h_mean": ["48.5"],
            "a_mean": ["100000"],
        })
        mock_spark = MagicMock()
        mock_sdf = MagicMock()
        mock_spark.createDataFrame.return_value = mock_sdf
        mock_sdf.withColumn.return_value = mock_sdf

        pandas_to_spark(pdf, mock_spark)
        # pd.to_numeric of string "48.5" -> float64, "100000" -> int64
        assert pdf["h_mean"].dtype == "float64"
        assert pd.api.types.is_numeric_dtype(pdf["a_mean"])

    def test_dots_and_spaces_in_column_names_replaced(self):
        pdf = pd.DataFrame({"col.name": [1], "col name": [2]})
        mock_spark = MagicMock()
        mock_sdf = MagicMock()
        mock_spark.createDataFrame.return_value = mock_sdf
        mock_sdf.withColumn.return_value = mock_sdf

        pandas_to_spark(pdf, mock_spark)
        assert "col_name" in pdf.columns
        # Both cols should have been renamed to col_name
        assert all("." not in c and " " not in c for c in pdf.columns)

    def test_missing_numeric_columns_ignored(self):
        # DataFrame that has no numeric columns at all
        pdf = pd.DataFrame({"occ_code": ["11-1011"], "occ_title": ["Chief Execs"]})
        mock_spark = MagicMock()
        mock_sdf = MagicMock()
        mock_spark.createDataFrame.return_value = mock_sdf
        mock_sdf.withColumn.return_value = mock_sdf

        # Should not raise even though none of the NUMERIC_COLUMNS are present
        result = pandas_to_spark(pdf, mock_spark)
        assert result is not None


# ---------------------------------------------------------------------------
# Constants / registry tests
# ---------------------------------------------------------------------------

class TestConstants:
    def test_dataset_registry_has_expected_keys(self):
        expected = {"national", "state", "metro", "industry", "all_data"}
        assert set(DATASET_REGISTRY.keys()) == expected

    def test_registry_entries_have_required_fields(self):
        for name, entry in DATASET_REGISTRY.items():
            assert "url_template" in entry, f"{name} missing url_template"
            assert "description" in entry, f"{name} missing description"
            assert "{base}" in entry["url_template"]
            assert "{yy}" in entry["url_template"]

    def test_bls_null_values_contains_expected(self):
        assert "**" in BLS_NULL_VALUES
        assert "*" in BLS_NULL_VALUES
        assert "#" in BLS_NULL_VALUES
        assert "~" in BLS_NULL_VALUES
        assert "-" in BLS_NULL_VALUES
        assert "" in BLS_NULL_VALUES

    def test_numeric_columns_non_empty(self):
        assert len(NUMERIC_COLUMNS) > 0

    def test_column_renames_maps_group_to_o_group(self):
        assert COLUMN_RENAMES["group"] == "o_group"

    def test_column_renames_maps_prim_state_to_area(self):
        assert COLUMN_RENAMES["prim_state"] == "area"

    def test_all_numeric_columns_in_renames(self):
        # Every numeric column should also appear as a key in COLUMN_RENAMES
        for col in NUMERIC_COLUMNS:
            assert col in COLUMN_RENAMES, f"{col} not in COLUMN_RENAMES"


# ---------------------------------------------------------------------------
# main() integration tests (heavily mocked)
# ---------------------------------------------------------------------------

class TestMain:
    def _setup_main_mocks(self):
        """Return patch objects for main() dependencies."""
        mock_getResolved = MagicMock(return_value={
            "JOB_NAME": "test_job",
            "BLS_RELEASE_YEAR": "2024",
            "BLS_RELEASE_MONTH": "may",
            "DATASETS": "national",
            "BLS_BASE_URL": "https://www.bls.gov",
        })

        mock_cave_instance = MagicMock()
        mock_cave_instance.spark = MagicMock()
        mock_cave_instance.get_job_param_redownload.return_value = False
        mock_cave_instance.bucket = "bls-raw-dev"
        mock_cave_instance.folder = "oes"
        mock_cave_instance.download_to_s3.return_value = "s3://bls-raw-dev/oes/archive/national.zip"

        mock_s3_obj = MagicMock()
        mock_s3_obj.__getitem__ = MagicMock(side_effect=lambda k: {
            "Body": MagicMock(read=MagicMock(return_value=b"fake zip content"))
        }[k])
        mock_cave_instance.get_s3_object.return_value = mock_s3_obj
        mock_cave_instance.to_glue_table.return_value = True

        mock_cave_class = MagicMock(return_value=mock_cave_instance)

        return mock_getResolved, mock_cave_class, mock_cave_instance

    @patch("bls_data.extract_xlsx_files", return_value=[])
    @patch("bls_data.Cave")
    @patch("bls_data.getResolvedOptions")
    def test_main_no_xlsx_in_zip(self, mock_resolved, mock_cave_cls, mock_extract):
        mock_resolved.return_value = {
            "JOB_NAME": "test_job",
            "BLS_RELEASE_YEAR": "2024",
            "BLS_RELEASE_MONTH": "may",
            "DATASETS": "national",
            "BLS_BASE_URL": "https://www.bls.gov",
        }
        mock_cave = MagicMock()
        mock_cave.spark = MagicMock()
        mock_cave.get_job_param_redownload.return_value = False
        mock_cave.bucket = "bls-raw-dev"
        mock_cave.folder = "oes"
        mock_cave.download_to_s3.return_value = "s3://bls-raw-dev/oes/archive/national.zip"

        body_mock = MagicMock()
        body_mock.read.return_value = b"PK\x03\x04"  # minimal zip header
        mock_cave.get_s3_object.return_value = {"Body": body_mock}
        mock_cave_cls.return_value = mock_cave

        # Patch open/zipfile to avoid real file I/O in the temp dir part
        with patch("builtins.open", MagicMock()):
            bls_data.main()

        mock_cave.close.assert_called_once()

    @patch("bls_data.Cave")
    @patch("bls_data.getResolvedOptions")
    def test_main_invalid_year_raises(self, mock_resolved, mock_cave_cls):
        mock_resolved.return_value = {
            "JOB_NAME": "test_job",
            "BLS_RELEASE_YEAR": "20",
            "BLS_RELEASE_MONTH": "may",
            "DATASETS": "national",
            "BLS_BASE_URL": "https://www.bls.gov",
        }
        mock_cave = MagicMock()
        mock_cave.spark = MagicMock()
        mock_cave.get_job_param_redownload.return_value = False
        mock_cave._raise_error.side_effect = Exception("bad year")
        mock_cave_cls.return_value = mock_cave

        with pytest.raises(Exception, match="bad year"):
            bls_data.main()

    @patch("bls_data.Cave")
    @patch("bls_data.getResolvedOptions")
    def test_main_unknown_dataset_raises(self, mock_resolved, mock_cave_cls):
        mock_resolved.return_value = {
            "JOB_NAME": "test_job",
            "BLS_RELEASE_YEAR": "2024",
            "BLS_RELEASE_MONTH": "may",
            "DATASETS": "nonexistent_dataset",
            "BLS_BASE_URL": "https://www.bls.gov",
        }
        mock_cave = MagicMock()
        mock_cave.spark = MagicMock()
        mock_cave.get_job_param_redownload.return_value = False
        mock_cave._raise_error.side_effect = Exception("unknown dataset")
        mock_cave_cls.return_value = mock_cave

        with pytest.raises(Exception, match="unknown dataset"):
            bls_data.main()
