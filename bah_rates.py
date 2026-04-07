"""
bah_rates.py — BAH Rates Scraper (Cave-integrated, Glue-only)
==============================================================
Stage : raw
Job   : bah_rates_ingest

Downloads "All BAH Rates" and "Non-Locality BAH Rates" reference files from
the DoD travel site and streams them directly to Cave's S3 bucket — no
local filesystem staging.

    https://www.travel.dod.mil/Allowances/Basic-Allowance-for-Housing/BAH-Rate-Lookup/

The lookup page itself is an interactive widget, but the underlying datasets
are published as static PDFs (and sometimes XLSX) at predictable URLs under
/Portals/119/Documents/BAH/. This job hits those URLs directly via
cave.download_to_s3, which handles URL → S3 in one step.

What it does
------------
1. Resolves the target year from Glue job params (defaults to current year).
2. Locates the latest published "All BAH Rates" and "Non-Locality" files,
   falling back to the previous year if the requested year isn't out yet.
3. Streams each file straight from the DoD URL to Cave's S3 bucket via
   cave.download_to_s3 (no local temp files).
4. Logs all events through Cave's structured pipeline log.

Runtime arguments (Glue job parameters)
---------------------------------------
--JOB_NAME      Glue job name (standard)
--BAH_YEAR      (optional) Year to fetch; defaults to current year
--redownload    (optional) "true" to force re-download of existing files
"""

import urllib.request
from datetime import datetime

from cave_spark import Cave


ALL_RATES_BASE = (
    "https://www.travel.dod.mil/Portals/119/Documents/BAH/"
    "BAH_Rates_All_Locations_All_Pay_Grades/PDF-Excel"
)
NON_LOCALITY_BASE = (
    "https://www.travel.dod.mil/Portals/119/Documents/BAH/"
    "PDF_Non-Locality-BAH-Rates"
)

S3_PREFIX = "bah_rates"


# ── Helpers ──────────────────────────────────────────────────────────────────

def url_exists(url: str) -> bool:
    """Lightweight HEAD probe — the DoD portal returns 200/404 without auth."""
    try:
        req = urllib.request.Request(url, method="HEAD")
        with urllib.request.urlopen(req, timeout=15) as resp:
            return resp.status == 200
    except Exception:
        return False


def find_all_rates_url(year: int):
    """
    Locate the 'All BAH Rates' file. Tries XLSX first, then PDF, and
    falls back to the previous year if the requested year isn't published yet.
    Returns (url, year_found) or (None, None).
    """
    for y in (year, year - 1):
        for ext in ("xlsx", "pdf"):
            url = f"{ALL_RATES_BASE}/{y}_BAH_Rates.{ext}"
            if url_exists(url):
                return url, y
    return None, None


def find_non_locality_url(year: int):
    """
    Locate the 'Non-Locality BAH Rates' file. DoD sometimes appends an 'a'
    suffix when the file is revised mid-year. Falls back to the previous
    year if the requested year isn't published yet.
    Returns (url, year_found) or (None, None).
    """
    for y in (year, year - 1):
        for suffix in ("a", ""):
            url = f"{NON_LOCALITY_BASE}/{y}{suffix}-Non-Locality-BAH-Rates.pdf"
            if url_exists(url):
                return url, y
    return None, None


def ingest(cave: Cave, url: str, filename: str, redownload: bool) -> None:
    """Stream a single URL to Cave's S3 bucket under the bah_rates/ prefix."""
    cave.put_to_log(
        area="job",
        rulename="ingest",
        rulestatus="info",
        ruledetail=f"streaming {url} -> s3://{cave.bucket}/{cave.folder}/{S3_PREFIX}/{filename}",
    )
    result = cave.download_to_s3(
        url=url,
        set_file_name=f"{S3_PREFIX}/{filename}",
        redownload=redownload,
    )
    cave.put_to_log(
        area="job",
        rulename="ingest",
        rulestatus="passed",
        ruledetail=f"{filename}: {result or 'already present'}",
    )


# ── Entry point ──────────────────────────────────────────────────────────────

def main():
    # ── Initialise Cave ──────────────────────────────────────────────────────
    cave = Cave(
        program="bah",
        datasourcename="bah",
        datasetname="bah_rates",
        phase="raw",
    )

    # JOB_NAME is always required; BAH_YEAR is optional
    try:
        args = cave.get_job_params(["JOB_NAME", "BAH_YEAR"])
        year = int(args["BAH_YEAR"].strip())
    except Exception:
        args = cave.get_job_params(["JOB_NAME"])
        year = datetime.now().year
    cave.jobname = args["JOB_NAME"]
    redownload = cave.get_job_param_redownload()

    cave.put_to_log(
        area="job",
        rulename="configuration",
        rulestatus="info",
        ruledetail=f"target year: {year}, redownload: {redownload}",
    )

    # ── All BAH rates ────────────────────────────────────────────────────────
    url, found_year = find_all_rates_url(year)
    if url:
        if found_year != year:
            cave.put_to_log(
                area="job",
                rulename="all_rates",
                rulestatus="info",
                ruledetail=f"{year} not published yet — falling back to {found_year}",
            )
        ext = url.rsplit(".", 1)[-1]
        ingest(cave, url, f"{found_year}_BAH_Rates.{ext}", redownload)
    else:
        cave.put_to_log(
            area="job",
            rulename="all_rates",
            rulestatus="warning",
            ruledetail=f"no 'All BAH Rates' file found for {year}",
        )

    # ── Non-locality rates ───────────────────────────────────────────────────
    url, found_year = find_non_locality_url(year)
    if url:
        if found_year != year:
            cave.put_to_log(
                area="job",
                rulename="non_locality",
                rulestatus="info",
                ruledetail=f"{year} not published yet — falling back to {found_year}",
            )
        filename = url.rsplit("/", 1)[-1]
        ingest(cave, url, filename, redownload)
    else:
        cave.put_to_log(
            area="job",
            rulename="non_locality",
            rulestatus="warning",
            ruledetail=f"no 'Non-Locality BAH Rates' file found for {year}",
        )

    cave.put_to_log(
        area="job",
        rulename="complete",
        rulestatus="passed",
        ruledetail="bah rates ingest complete",
    )

    cave.close()


if __name__ == "__main__":
    main()
