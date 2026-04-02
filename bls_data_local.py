"""
bls_data_local.py — BLS OES Raw Ingest (local / standalone)
============================================================
No AWS dependencies. Downloads ZIPs directly from BLS, extracts XLSX files,
normalises and cleans the data, and writes partitioned Parquet to a local
output directory.

Output layout
-------------
output/oes/
    release_year=2024/
        release_month=may/
            national.parquet
            state.parquet

Usage
-----
    # From pre-downloaded ZIPs (recommended — BLS blocks programmatic downloads):
    python bls_data_local.py \
        --release-year 2024 \
        --release-month may \
        --datasets national,state \
        --input-dir ./zips

    # Attempt direct download (may fail with 403):
    python bls_data_local.py \
        --release-year 2024 \
        --release-month may \
        --datasets national,state \
        --output-dir ./output

Input ZIPs should be named to match the dataset: national.zip, state.zip, etc.
"""

import argparse
import os
import subprocess
import zipfile
import time
import tempfile
from datetime import datetime, timezone
from typing import Optional

import pandas as pd
import openpyxl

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

def log(level: str, rule: str, detail: str):
    """Print a structured log line to stdout."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] [{level.upper():7s}] {rule}: {detail}")


def build_url(base: str, template: str, year: str) -> str:
    """Substitute {base} and {yy} in a URL template."""
    if len(year) < 4:
        raise ValueError(f"Year must be 4 digits, got: {year}")
    yy = year[-2:]
    return template.format(base=base, yy=yy)


def download_zip(url: str, dest_path: str, redownload: bool = False) -> str:
    """Download a ZIP from a URL to a local path using curl. Skip if already cached."""
    if os.path.exists(dest_path) and not redownload:
        log("info", "download", f"cached, skipping: {os.path.basename(dest_path)}")
        return dest_path

    log("info", "download", f"downloading {url}")
    result = subprocess.run(
        [
            "curl", "-sL", "--compressed",
            "-H", "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "-H", "Accept-Language: en-US,en;q=0.9",
            "-H", "Accept-Encoding: gzip, deflate, br",
            "-H", "Connection: keep-alive",
            "-A", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "-o", dest_path,
            "-w", "%{http_code}",
            url,
        ],
        capture_output=True, text=True,
    )
    status_code = result.stdout.strip()
    if status_code != "200":
        if os.path.exists(dest_path):
            os.remove(dest_path)
        raise RuntimeError(f"download failed with HTTP {status_code}")
    log("passed", "download", f"saved to {dest_path}")
    return dest_path


def extract_xlsx_files(zip_path: str, dest_dir: str) -> list[str]:
    """Extract all XLSX files from a ZIP archive."""
    extracted = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for name in zf.namelist():
            if name.lower().endswith(".xlsx") and not name.startswith("__MACOSX"):
                out_path = os.path.join(dest_dir, os.path.basename(name))
                with zf.open(name) as src, open(out_path, "wb") as dst:
                    dst.write(src.read())
                extracted.append(out_path)
                log("info", "extract_xlsx", f"extracted: {os.path.basename(name)}")
    return extracted


def normalise_header(raw: str) -> str:
    """Lowercase, strip, collapse spaces/dashes to underscores."""
    return raw.strip().lower().replace(" ", "_").replace("-", "_")


def read_xlsx_to_pandas(xlsx_path: str, dataset: str) -> Optional[pd.DataFrame]:
    """
    Read all sheets from an XLSX file into a single pandas DataFrame.
    - Normalises column names
    - Replaces BLS suppression markers with None
    - Casts numeric columns to float64
    - Adds audit columns (_dataset, _source_file)
    Returns None if no usable sheets are found.
    """
    filename = os.path.basename(xlsx_path)
    log("info", "read_xlsx", f"[{dataset}] reading: {filename}")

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
        # Drop duplicate columns (can happen when multiple headers normalise to the same name)
        df = df.loc[:, ~df.columns.duplicated()]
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
        log("info", "read_xlsx",
            f"sheet '{sheet_name}': {len(df):,} rows, {len(df.columns)} cols")

    wb.close()

    if not sheet_frames:
        log("warning", "read_xlsx", f"[{dataset}] no usable sheets in {filename}")
        return None

    combined = pd.concat(sheet_frames, ignore_index=True)
    log("info", "read_xlsx", f"[{dataset}] {filename} total rows: {len(combined):,}")
    return combined


# ── Entry point ──────────────────────────────────────────────────────────────

def main():
    parser = argparse.ArgumentParser(description="BLS OES local ingest")
    parser.add_argument("--release-year", required=True, help="e.g. 2024")
    parser.add_argument("--release-month", required=True, help="e.g. may")
    parser.add_argument("--datasets", required=True,
                        help="Comma-separated: national,state,metro,industry,all_data")
    parser.add_argument("--input-dir", default=None,
                        help="Directory containing pre-downloaded ZIPs (national.zip, state.zip, etc.)")
    parser.add_argument("--base-url", default="https://www.bls.gov",
                        help="BLS website base URL (used when --input-dir not provided)")
    parser.add_argument("--output-dir", default="./output",
                        help="Local directory for Parquet output")
    parser.add_argument("--redownload", action="store_true",
                        help="Force re-download of cached ZIPs")
    args = parser.parse_args()

    release_year = args.release_year.strip()
    release_month = args.release_month.strip().lower()
    requested = [d.strip().lower() for d in args.datasets.split(",")]
    input_dir = args.input_dir
    bls_base = args.base_url.rstrip("/")
    output_dir = args.output_dir
    redownload = args.redownload

    # Validate year format
    if len(release_year) != 4 or not release_year.isdigit():
        raise ValueError(f"release-year must be a 4-digit year, got: {release_year}")

    log("info", "configuration",
        f"release: {release_month} {release_year}, "
        f"datasets: {', '.join(requested)}, redownload: {redownload}")

    # Validate requested datasets
    unknown = [d for d in requested if d not in DATASET_REGISTRY]
    if unknown:
        raise ValueError(
            f"unknown dataset(s): {unknown}. "
            f"valid options: {list(DATASET_REGISTRY.keys())}"
        )

    # Create output and cache directories
    cache_dir = os.path.join(output_dir, ".cache")
    os.makedirs(cache_dir, exist_ok=True)

    all_frames = []
    run_summary = []

    with tempfile.TemporaryDirectory(prefix="bls_oes_", ignore_cleanup_errors=True) as tmp_dir:
        for dataset in requested:
            t0 = time.time()
            registry = DATASET_REGISTRY[dataset]
            url = build_url(bls_base, registry["url_template"], release_year)

            try:
                log("info", "dataset_start", f"starting ingest for {dataset}")

                # 1. Locate or download ZIP
                local_zip = None
                if input_dir:
                    os.makedirs(input_dir, exist_ok=True)
                    # Try dataset name (national.zip) and original BLS name (oesm24nat.zip)
                    bls_filename = url.rsplit("/", 1)[-1]
                    candidates = [
                        os.path.join(input_dir, f"{dataset}.zip"),
                        os.path.join(input_dir, bls_filename),
                    ]
                    for path in candidates:
                        if os.path.exists(path):
                            local_zip = path
                            break
                    if local_zip is None:
                        raise FileNotFoundError(
                            f"no ZIP found for '{dataset}' in {input_dir}. "
                            f"Download it from: {url}\n"
                            f"Save as: {candidates[0]} or {candidates[1]}")
                    log("info", "input", f"using local file: {local_zip}")

                if local_zip is None:
                    zip_path = os.path.join(cache_dir, f"{dataset}.zip")
                    download_zip(url, zip_path, redownload=redownload)
                    local_zip = zip_path

                # 2. Extract XLSX files from the ZIP
                xlsx_files = extract_xlsx_files(local_zip, tmp_dir)
                if not xlsx_files:
                    log("warning", "extract_xlsx", f"no xlsx files in zip for {dataset}")
                    continue

                log("info", "extract_xlsx",
                    f"extracted {len(xlsx_files)} xlsx file(s) for {dataset}")

                # 3. Read XLSX files into pandas and combine
                frames = []
                for xlsx_path in xlsx_files:
                    pdf = read_xlsx_to_pandas(xlsx_path, dataset)
                    if pdf is not None:
                        frames.append(pdf)

                if not frames:
                    log("warning", "read_xlsx", f"all xlsx sheets empty for {dataset}")
                    continue

                combined_pdf = pd.concat(frames, ignore_index=True)
                total_rows = len(combined_pdf)

                # 4. Add partition and audit columns
                combined_pdf["release_year"] = release_year
                combined_pdf["release_month"] = release_month
                combined_pdf["_ingested_at"] = datetime.now(timezone.utc).isoformat()

                all_frames.append(combined_pdf)

                elapsed = time.time() - t0
                log("passed", "dataset_complete",
                    f"{dataset}: {total_rows} rows in {elapsed:.1f}s")
                run_summary.append({
                    "dataset": dataset,
                    "rows": total_rows,
                    "duration": f"{elapsed:.1f}s",
                    "status": "SUCCESS",
                })

            except Exception as exc:
                elapsed = time.time() - t0
                log("failed", "dataset_failed",
                    f"{dataset} failed after {elapsed:.1f}s: {exc}")
                run_summary.append({
                    "dataset": dataset,
                    "rows": 0,
                    "duration": f"{elapsed:.1f}s",
                    "status": f"FAILED: {exc}",
                })
                continue

    # ── Write partitioned Parquet locally ─────────────────────────────────────
    if all_frames:
        combined = pd.concat(all_frames, ignore_index=True)

        for (year, month, ds), group in combined.groupby(
            ["release_year", "release_month", "_dataset"]
        ):
            part_dir = os.path.join(
                output_dir, "oes",
                f"release_year={year}",
                f"release_month={month}",
            )
            os.makedirs(part_dir, exist_ok=True)
            parquet_path = os.path.join(part_dir, f"{ds}.parquet")
            group.to_parquet(parquet_path, index=False)
            log("info", "write_parquet",
                f"{ds}: {len(group):,} rows -> {parquet_path}")

        log("passed", "write_complete",
            f"wrote {len(all_frames)} dataset(s) to {output_dir}/oes/")

    # ── Final status ─────────────────────────────────────────────────────────
    failures = [e for e in run_summary if e["status"] != "SUCCESS"]
    if failures:
        failed_names = [e["dataset"] for e in failures]
        raise RuntimeError(
            f"one or more datasets failed: {failed_names}. see log above."
        )

    log("passed", "done", "pipeline complete")


if __name__ == "__main__":
    main()
