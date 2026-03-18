"""
script.py — BLS OES Raw Ingest (Cave-integrated)
=================================================
Stage : raw
Job   : bls_oes_ingest

What it does
------------
1. Downloads each BLS OES ZIP to S3 via Cave for archival.
2. Fetches the archived ZIP from S3 and extracts XLSX files locally.
3. Reads each XLSX sheet with pandas + openpyxl, normalises column names,
   coerces suppressed BLS values to null, and casts numeric columns.
4. Converts each pandas DataFrame to a Spark DataFrame.
5. Writes partitioned Parquet to S3 and registers a Glue catalog table via Cave.
6. Logs all pipeline events to Cave's structured pipeline log.

Partition layout on S3
-----------------------
s3://<BUCKET>/oes/
    release_year=2024/
        release_month=may/
            _dataset=national/   *.parquet
            _dataset=state/      *.parquet
            _dataset=metro/      *.parquet

Archive layout (raw ZIPs):
    s3://<BUCKET>/oes/archive/national.zip
    s3://<BUCKET>/oes/archive/state.zip

Runtime arguments
-----------------
--JOB_NAME             Glue job name (standard)
--BLS_RELEASE_YEAR     e.g. 2024
--BLS_RELEASE_MONTH    e.g. may
--DATASETS             Comma-separated: national,state,metro,industry,all_data
--BLS_BASE_URL         BLS website base URL
--redownload           (optional) "true" to force re-download of existing files
"""

import sys
import os
import zipfile
import time
import tempfile
from typing import Optional

import pandas as pd
import openpyxl  # required by read_xlsx_to_pandas

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F

# Cave is loaded via --extra-py-files from the S3 dependency bucket
from cave_spark import Cave

# ── BLS dataset registry ────────────────────────────────────────────────────

DATASET_REGISTRY = {
    "national": {
        "url_template": "{base}/oes/special-requests/oesm{yy}nat.zip",
        "description": "National occupational employment and wage estimates",
    },
    "state": {
        "url_template": "{base}/oes/special-requests/oesm{yy}st.zip",
        "description": "State occupational employment and wage estimates",
    },
    "metro": {
        "url_template": "{base}/oes/special-requests/oesm{yy}ma.zip",
        "description": "Metropolitan and nonmetropolitan area estimates",
    },
    "industry": {
        "url_template": "{base}/oes/special-requests/oesm{yy}in4.zip",
        "description": "National industry-specific estimates",
    },
    "all_data": {
        "url_template": "{base}/oes/special-requests/oesm{yy}all.zip",
        "description": "All data combined",
    },
}

# BLS suppression / flag values that should become null in numeric columns
BLS_NULL_VALUES = {"**", "*", "#", "~", "-", "", "nan", "NaN", "N/A", "n/a"}

# Canonical lowercase column name mapping — normalises BLS header variants
COLUMN_RENAMES = {
    "occ_code":     "occ_code",
    "occ_title":    "occ_title",
    "o_group":      "o_group",
    "group":        "o_group",
    "tot_emp":      "tot_emp",
    "emp_prse":     "emp_prse",
    "jobs_1000":    "jobs_1000",
    "loc_quotient": "loc_quotient",
    "pct_total":    "pct_total",
    "pct_rpt":      "pct_rpt",
    "h_mean":       "h_mean",
    "a_mean":       "a_mean",
    "mean_prse":    "mean_prse",
    "h_pct10":      "h_pct10",
    "h_pct25":      "h_pct25",
    "h_median":     "h_median",
    "h_pct75":      "h_pct75",
    "h_pct90":      "h_pct90",
    "a_pct10":      "a_pct10",
    "a_pct25":      "a_pct25",
    "a_median":     "a_median",
    "a_pct75":      "a_pct75",
    "a_pct90":      "a_pct90",
    "annual":       "annual",
    "hourly":       "hourly",
    "area":         "area",
    "area_title":   "area_title",
    "area_type":    "area_type",
    "naics":        "naics",
    "naics_title":  "naics_title",
    "i_group":      "i_group",
    "own_code":     "own_code",
    "own_title":    "own_title",
    "prim_state":   "area",           # alias used in some sheets
}

# Columns that should be cast to double (numeric)
NUMERIC_COLUMNS = {
    "tot_emp", "emp_prse", "jobs_1000", "loc_quotient", "pct_total", "pct_rpt",
    "h_mean", "a_mean", "mean_prse",
    "h_pct10", "h_pct25", "h_median", "h_pct75", "h_pct90",
    "a_pct10", "a_pct25", "a_median", "a_pct75", "a_pct90",
}


# ── Helpers ──────────────────────────────────────────────────────────────────

def build_url(base: str, template: str, year: str) -> str:
    """Substitute {base} and {yy} in a URL template."""
    if len(year) < 4:
        raise ValueError(f"Year must be 4 digits, got: {year}")
    yy = year[-2:]
    return template.format(base=base, yy=yy)


def extract_xlsx_files(zip_path: str, dest_dir: str, cave: Cave) -> list[str]:
    """
    Extract all XLSX files from a ZIP archive.
    Returns a list of extracted file paths.
    """
    extracted = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for name in zf.namelist():
            if name.lower().endswith(".xlsx") and not name.startswith("__MACOSX"):
                out_path = os.path.join(dest_dir, os.path.basename(name))
                with zf.open(name) as src, open(out_path, "wb") as dst:
                    dst.write(src.read())
                extracted.append(out_path)
                cave.put_to_log(
                    area="job",
                    rulename="extract_xlsx",
                    rulestatus="info",
                    ruledetail=f"extracted: {os.path.basename(name)}",
                )
    return extracted


def normalise_header(raw: str) -> str:
    """Lowercase, strip, collapse spaces/dashes to underscores."""
    return raw.strip().lower().replace(" ", "_").replace("-", "_")


def read_xlsx_to_pandas(xlsx_path: str, dataset: str, cave: Cave) -> Optional[pd.DataFrame]:
    """
    Read all sheets from an XLSX file into a single pandas DataFrame.
    - Normalises column names
    - Replaces BLS suppression markers with None
    - Casts numeric columns to float64
    - Adds audit columns (_dataset, _source_file)
    Returns None if no usable sheets are found.
    """
    filename = os.path.basename(xlsx_path)
    cave.put_to_log(
        area="job",
        rulename="read_xlsx",
        rulestatus="info",
        ruledetail=f"[{dataset}] reading: {filename}",
    )

    wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
    sheet_frames = []

    for sheet_name in wb.sheetnames:
        ws = wb[sheet_name]
        data = list(ws.values)

        if len(data) < 2:
            continue

        raw_headers = [str(c) if c is not None else "" for c in data[0]]
        norm_headers = [
            COLUMN_RENAMES.get(normalise_header(h), normalise_header(h))
            for h in raw_headers
        ]

        rows = [list(row) for row in data[1:] if any(c is not None for c in row)]
        if not rows:
            continue

        df = pd.DataFrame(rows, columns=norm_headers)
        df = df.dropna(axis=1, how="all")

        # Replace BLS suppression values with None in numeric columns
        for col in df.columns:
            if col not in NUMERIC_COLUMNS:
                continue
            mask = df[col].astype(str).str.strip().isin(BLS_NULL_VALUES)
            df.loc[mask, col] = None
            df[col] = pd.to_numeric(df[col], errors="coerce")

        # Clean string columns
        str_cols = [c for c in df.columns if c not in NUMERIC_COLUMNS]
        for col in str_cols:
            df[col] = (
                df[col]
                .astype(str)
                .str.strip()
                .replace({"None": None, "nan": None, "": None})
            )

        df["_dataset"] = dataset
        df["_source_file"] = f"{filename}:{sheet_name}"

        sheet_frames.append(df)
        cave.put_to_log(
            area="job",
            rulename="read_xlsx",
            rulestatus="info",
            ruledetail=f"sheet '{sheet_name}': {len(df):,} rows, {len(df.columns)} cols",
        )

    wb.close()

    if not sheet_frames:
        cave.put_to_log(
            area="job",
            rulename="read_xlsx",
            rulestatus="warning",
            ruledetail=f"[{dataset}] no usable sheets found in {filename}",
        )
        return None

    combined = pd.concat(sheet_frames, ignore_index=True)
    cave.put_to_log(
        area="job",
        rulename="read_xlsx",
        rulestatus="info",
        ruledetail=f"[{dataset}] {filename} total rows: {len(combined):,}",
    )
    return combined


def pandas_to_spark(pdf: pd.DataFrame, spark: SparkSession) -> DataFrame:
    """
    Convert pandas DataFrame to Spark DataFrame.
    All columns arrive as string or double to avoid schema inference surprises.
    Adds _ingested_at timestamp.
    """
    pdf.columns = [c.replace(".", "_").replace(" ", "_") for c in pdf.columns]

    for col in NUMERIC_COLUMNS:
        if col in pdf.columns:
            pdf[col] = pd.to_numeric(pdf[col], errors="coerce")

    sdf = spark.createDataFrame(pdf)
    sdf = sdf.withColumn("_ingested_at", F.current_timestamp())
    return sdf


# ── Entry point ──────────────────────────────────────────────────────────────

def main():
    # ── Glue job parameters ──────────────────────────────────────────────────
    args = getResolvedOptions(sys.argv, [
        "JOB_NAME",
        "BLS_RELEASE_YEAR",
        "BLS_RELEASE_MONTH",
        "DATASETS",
        "BLS_BASE_URL",
    ])

    # ── Initialise Cave ──────────────────────────────────────────────────────
    cave = Cave(
        program="bls",
        datasourcename="bls",
        datasetname="oes",
        phase="raw",
        jobname=args["JOB_NAME"],
    )
    spark = cave.spark
    redownload = cave.get_job_param_redownload()

    release_year = args["BLS_RELEASE_YEAR"].strip()
    release_month = args["BLS_RELEASE_MONTH"].strip().lower()
    requested = [d.strip().lower() for d in args["DATASETS"].split(",")]
    bls_base = args["BLS_BASE_URL"].rstrip("/")

    # Validate year format
    if len(release_year) != 4 or not release_year.isdigit():
        cave._raise_error(
            f"bls_release_year must be a 4-digit year, got: {release_year}"
        )

    cave.put_to_log(
        area="job",
        rulename="configuration",
        rulestatus="info",
        ruledetail=(
            f"release: {release_month} {release_year}, "
            f"datasets: {', '.join(requested)}, redownload: {redownload}"
        ),
    )

    # Validate requested datasets
    unknown = [d for d in requested if d not in DATASET_REGISTRY]
    if unknown:
        cave._raise_error(
            f"unknown dataset(s): {unknown}. "
            f"valid options: {list(DATASET_REGISTRY.keys())}"
        )

    # ── Per-dataset processing ───────────────────────────────────────────────
    all_spark_dfs = []
    run_summary = []

    with tempfile.TemporaryDirectory(prefix="bls_oes_") as tmp_dir:
        for dataset in requested:
            t0 = time.time()
            registry = DATASET_REGISTRY[dataset]
            url = build_url(bls_base, registry["url_template"], release_year)

            try:
                cave.put_to_log(
                    area="job",
                    rulename="dataset_start",
                    rulestatus="info",
                    ruledetail=f"starting ingest for {dataset} from {url}",
                )

                # 1. Archive raw ZIP to S3 via Cave.
                #    Uses archive/ prefix so ZIPs don't collide with Parquet output.
                zip_filename = f"archive/{dataset}.zip"
                zip_s3_result = cave.download_to_s3(
                    url=url,
                    set_file_name=zip_filename,
                    redownload=redownload,
                )

                # 2. Fetch the ZIP from S3 to local temp for extraction.
                #    download_to_s3 returns None when the file already existed
                #    and redownload was not requested, so we build the URL ourselves
                #    in that case.
                zip_s3_url = (
                    zip_s3_result
                    or f"s3://{cave.bucket}/{cave.folder}/{zip_filename}"
                )
                s3_obj = cave.get_s3_object(zip_s3_url)
                if s3_obj is None:
                    raise FileNotFoundError(
                        f"zip not available at {zip_s3_url}"
                    )

                local_zip_path = os.path.join(tmp_dir, f"{dataset}.zip")
                with open(local_zip_path, "wb") as f:
                    f.write(s3_obj["Body"].read())

                cave.put_to_log(
                    area="job",
                    rulename="fetch_from_s3",
                    rulestatus="passed",
                    ruledetail=f"fetched {dataset}.zip from s3 to local",
                )

                # 3. Extract XLSX files from the ZIP
                xlsx_files = extract_xlsx_files(local_zip_path, tmp_dir, cave)
                if not xlsx_files:
                    cave.put_to_log(
                        area="job",
                        rulename="extract_xlsx",
                        rulestatus="warning",
                        ruledetail=f"no xlsx files in zip for {dataset}",
                    )
                    continue

                cave.put_to_log(
                    area="job",
                    rulename="extract_xlsx",
                    rulestatus="info",
                    ruledetail=(
                        f"extracted {len(xlsx_files)} xlsx file(s) for {dataset}"
                    ),
                )

                # 4. Read XLSX files into pandas and combine
                frames = []
                for xlsx_path in xlsx_files:
                    pdf = read_xlsx_to_pandas(xlsx_path, dataset, cave)
                    if pdf is not None:
                        frames.append(pdf)

                if not frames:
                    cave.put_to_log(
                        area="job",
                        rulename="read_xlsx",
                        rulestatus="warning",
                        ruledetail=f"all xlsx sheets empty for {dataset}",
                    )
                    continue

                combined_pdf = pd.concat(frames, ignore_index=True)
                total_rows = len(combined_pdf)

                # 5. Add partition columns
                combined_pdf["release_year"] = release_year
                combined_pdf["release_month"] = release_month

                cave.put_to_log(
                    area="job",
                    rulename="pandas_processing",
                    rulestatus="info",
                    ruledetail=f"{dataset}: {total_rows} rows ready for spark",
                )

                # 6. Convert to Spark DataFrame
                sdf = pandas_to_spark(combined_pdf, spark)
                all_spark_dfs.append(sdf)

                elapsed = time.time() - t0
                cave.put_to_log(
                    area="job",
                    rulename="dataset_complete",
                    rulestatus="passed",
                    ruledetail=f"{dataset}: {total_rows} rows in {elapsed:.1f}s",
                )
                run_summary.append({
                    "dataset": dataset,
                    "rows": total_rows,
                    "duration": f"{elapsed:.1f}s",
                    "status": "SUCCESS",
                })

            except Exception as exc:
                elapsed = time.time() - t0
                cave.put_to_log(
                    area="job",
                    rulename="dataset_failed",
                    rulestatus="failed",
                    ruledetail=f"{dataset} failed after {elapsed:.1f}s: {exc}",
                )
                run_summary.append({
                    "dataset": dataset,
                    "rows": 0,
                    "duration": f"{elapsed:.1f}s",
                    "status": f"FAILED: {exc}",
                })
                continue

    # ── Write combined data to Glue table ────────────────────────────────────
    if all_spark_dfs:
        if len(all_spark_dfs) == 1:
            combined_sdf = all_spark_dfs[0]
        else:
            combined_sdf = all_spark_dfs[0]
            for sdf in all_spark_dfs[1:]:
                combined_sdf = combined_sdf.unionByName(
                    sdf, allowMissingColumns=True
                )

        # Limit file count per partition to avoid small-file explosion
        combined_sdf = combined_sdf.coalesce(4)

        cave.put_to_log(
            area="job",
            rulename="write_table",
            rulestatus="info",
            ruledetail=(
                f"writing {len(all_spark_dfs)} dataset(s) to glue table oes"
            ),
        )

        cave.to_glue_table(
            combined_sdf,
            tablename="oes",
            partition_keys=["release_year", "release_month", "_dataset"],
        )

    # ── Final status ─────────────────────────────────────────────────────────
    failures = [e for e in run_summary if e["status"] != "SUCCESS"]
    if failures:
        failed_names = [e["dataset"] for e in failures]
        cave._raise_error(
            f"one or more datasets failed: {failed_names}. "
            "see pipeline log for details."
        )

    cave.close()


if __name__ == "__main__":
    main()
