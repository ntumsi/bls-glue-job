"""
opm_duty_stations_glue.py — OPM Duty Stations Glue Job (Cave-integrated)
=========================================================================
Stage : raw
Job   : opm_duty_stations_ingest

What it does
------------
1. Reads the duty stations CSV from S3 (uploaded by opm_duty_stations.py).
2. Normalises column names, cleans whitespace, and casts types.
3. Converts to a Spark DataFrame with an _ingested_at timestamp.
4. Writes partitioned Parquet to S3 and registers a Glue catalog table.

Expected CSV columns:
    Code, LPA, CBSA, CSA, City, County, State, Country

Partition layout on S3
-----------------------
s3://<BUCKET>/duty_stations/
    _snapshot=2024-04-02/   *.parquet

Runtime arguments
-----------------
--JOB_NAME          Glue job name (standard)
--S3_CSV_URI        s3:// path to the duty stations CSV
"""

import os
from io import StringIO
from datetime import datetime, timezone

import pandas as pd

from cave_spark import Cave

# ── Column definitions ───────────────────────────────────────────────────────

# Canonical lowercase column names
COLUMN_RENAMES = {
    "code":    "duty_station_code",
    "lpa":     "locality_pay_area",
    "cbsa":    "cbsa",
    "csa":     "csa",
    "city":    "city",
    "county":  "county",
    "state":   "state",
    "country": "country",
}

STRING_COLUMNS = set(COLUMN_RENAMES.values())


# ── Helpers ──────────────────────────────────────────────────────────────────

def normalise_header(raw: str) -> str:
    """Lowercase, strip, collapse spaces/dashes to underscores."""
    return raw.strip().lower().replace(" ", "_").replace("-", "_")


def read_csv_from_s3(cave: Cave, s3_uri: str) -> pd.DataFrame:
    """Read a CSV file from S3 into a pandas DataFrame via Cave."""
    cave.put_to_log(
        area="job",
        rulename="read_csv",
        rulestatus="info",
        ruledetail=f"reading CSV from {s3_uri}",
    )

    s3_obj = cave.get_s3_object(s3_uri)
    if s3_obj is None:
        cave._raise_error(f"CSV not found at {s3_uri}")

    csv_text = s3_obj["Body"].read().decode("utf-8")
    pdf = pd.read_csv(StringIO(csv_text), dtype=str)

    cave.put_to_log(
        area="job",
        rulename="read_csv",
        rulestatus="passed",
        ruledetail=f"read {len(pdf):,} rows, {len(pdf.columns)} columns",
    )
    return pdf


def clean_duty_stations(pdf: pd.DataFrame, cave: Cave) -> pd.DataFrame:
    """Normalise column names and clean string values."""
    # Normalise headers
    pdf.columns = [
        COLUMN_RENAMES.get(normalise_header(c), normalise_header(c))
        for c in pdf.columns
    ]

    # Drop duplicate columns
    pdf = pdf.loc[:, ~pdf.columns.duplicated()]

    # Clean all string columns
    for col in pdf.columns:
        if col in STRING_COLUMNS:
            pdf[col] = (
                pdf[col]
                .astype(str)
                .str.strip()
                .replace({"None": None, "nan": None, "": None})
            )

    initial = len(pdf)
    pdf = pdf.dropna(subset=["duty_station_code"])
    dropped = initial - len(pdf)

    if dropped:
        cave.put_to_log(
            area="job",
            rulename="clean",
            rulestatus="warning",
            ruledetail=f"dropped {dropped} rows with no duty_station_code",
        )

    cave.put_to_log(
        area="job",
        rulename="clean",
        rulestatus="passed",
        ruledetail=f"{len(pdf):,} rows after cleaning",
    )
    return pdf


# ── Entry point ──────────────────────────────────────────────────────────────

def main():
    # ── Initialise Cave ──────────────────────────────────────────────────────
    cave = Cave(
        program="opm",
        datasourcename="opm",
        datasetname="duty_stations",
        phase="raw",
    )

    args = cave.get_job_params(["JOB_NAME", "S3_CSV_URI"])
    cave.jobname = args["JOB_NAME"]
    s3_csv_uri = args["S3_CSV_URI"].strip()

    cave.put_to_log(
        area="job",
        rulename="configuration",
        rulestatus="info",
        ruledetail=f"source: {s3_csv_uri}",
    )

    # ── Read and clean ────────────────────────────────────────────────────────
    pdf = read_csv_from_s3(cave, s3_csv_uri)
    pdf = clean_duty_stations(pdf, cave)

    # Add snapshot date and ingestion metadata
    snapshot_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    pdf["_snapshot"] = snapshot_date

    cave.put_to_log(
        area="job",
        rulename="transform",
        rulestatus="info",
        ruledetail=f"{len(pdf):,} rows ready for spark, snapshot={snapshot_date}",
    )

    # ── Convert to Spark and write ────────────────────────────────────────────
    sdf = cave.pandas_to_spark(pdf)

    cave.put_to_log(
        area="job",
        rulename="write_table",
        rulestatus="info",
        ruledetail="writing to glue table duty_stations",
    )

    cave.to_glue_table(
        sdf,
        tablename="duty_stations",
        partition_keys=["_snapshot"],
    )

    cave.put_to_log(
        area="job",
        rulename="complete",
        rulestatus="passed",
        ruledetail=f"done — {len(pdf):,} duty stations written",
    )

    cave.close()


if __name__ == "__main__":
    main()
