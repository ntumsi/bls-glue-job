"""
opm_duty_stations.py — OPM Duty Stations Scraper + S3 Upload
=============================================================
Downloads the duty stations reference file from:
    https://data.opm.gov/data-standards/duty-stations

The OPM site is a Blazor app that generates the CSV export client-side,
so this scraper uses Playwright to automate a headless browser, click
the Export button, and capture the downloaded CSV.

When --s3-bucket is provided, the CSV is uploaded to S3 for the
Glue job (opm_duty_stations_glue.py) to process.

Columns in the export:
    Code, LPA, CBSA, CSA, City, County, State, Country

Usage
-----
    # Local only
    python opm_duty_stations.py

    # Download and upload to S3 for the Glue job
    python opm_duty_stations.py --s3-bucket opm-raw-dev-1234 --s3-prefix duty_stations/

    # Watch the browser
    python opm_duty_stations.py --headed

Requirements
------------
    pip install playwright boto3
    python -m playwright install chromium
"""

import argparse
import os
from datetime import datetime, timezone

import boto3
from playwright.sync_api import sync_playwright


OPM_URL = "https://data.opm.gov/data-standards/duty-stations"


def log(level: str, rule: str, detail: str):
    """Print a structured log line to stdout."""
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] [{level.upper():7s}] {rule}: {detail}")


def download_duty_stations(output_dir: str, headed: bool = False) -> str:
    """
    Launch a browser, navigate to the OPM duty stations page,
    click Export, and save the resulting CSV.
    Returns the path to the saved CSV file.
    """
    os.makedirs(output_dir, exist_ok=True)

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=not headed)
        context = browser.new_context(accept_downloads=True)
        page = context.new_page()

        log("info", "navigate", f"loading {OPM_URL}")
        page.goto(OPM_URL, wait_until="networkidle", timeout=60000)

        # Wait for the table to render (MudBlazor table)
        log("info", "wait", "waiting for data table to load")
        page.wait_for_selector("table", timeout=30000)

        # Find and click the Export button
        log("info", "export", "clicking Export button")
        export_button = page.get_by_role("button", name="Export")
        export_button.wait_for(state="visible", timeout=15000)

        # Listen for the download event triggered by the Export button
        with page.expect_download(timeout=30000) as download_info:
            export_button.click()

        download = download_info.value
        log("info", "download", f"captured download: {download.suggested_filename}")

        # Save the file
        timestamp = datetime.now().strftime("%Y%m%d")
        filename = f"duty_stations_{timestamp}.csv"
        dest_path = os.path.join(output_dir, filename)
        download.save_as(dest_path)

        browser.close()

    log("passed", "complete", f"saved to {dest_path}")
    return dest_path


def upload_to_s3(local_path: str, bucket: str, prefix: str) -> str:
    """Upload a local file to S3. Returns the S3 URI."""
    filename = os.path.basename(local_path)
    s3_key = f"{prefix}{filename}" if prefix else filename
    s3_client = boto3.client("s3")
    s3_client.upload_file(local_path, bucket, s3_key)
    s3_uri = f"s3://{bucket}/{s3_key}"
    log("passed", "s3_upload", f"uploaded to {s3_uri}")
    return s3_uri


def main():
    parser = argparse.ArgumentParser(
        description="Download OPM duty stations reference data")
    parser.add_argument("--output-dir", default="./output",
                        help="Directory to save the CSV (default: ./output)")
    parser.add_argument("--s3-bucket", default=None,
                        help="S3 bucket to upload the CSV to")
    parser.add_argument("--s3-prefix", default="duty_stations/",
                        help="S3 key prefix (default: duty_stations/)")
    parser.add_argument("--headed", action="store_true",
                        help="Run browser in headed mode (visible window)")
    args = parser.parse_args()

    csv_path = download_duty_stations(args.output_dir, headed=args.headed)

    # Print summary
    with open(csv_path, "r", encoding="utf-8") as f:
        lines = f.readlines()
    log("info", "summary", f"{len(lines) - 1:,} duty stations in {csv_path}")

    # Upload to S3 if requested
    if args.s3_bucket:
        upload_to_s3(csv_path, args.s3_bucket, args.s3_prefix)


if __name__ == "__main__":
    main()
