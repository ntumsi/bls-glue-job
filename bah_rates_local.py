"""
bah_rates_local.py — BAH Rates Scraper (local / standalone)
============================================================
Downloads "All BAH Rates" and "Non-Locality BAH Rates" reference files from
the DoD travel site to a local directory. No AWS dependencies.

    https://www.travel.dod.mil/Allowances/Basic-Allowance-for-Housing/BAH-Rate-Lookup/

The DoD site sits behind Akamai and requires a complete browser-like header
set (User-Agent, Referer, Sec-Fetch-* headers) — minimal urllib calls return
403, so this script shells out to curl which honours the full header bundle.

Usage
-----
    # Current year (default)
    python bah_rates_local.py

    # Specific year
    python bah_rates_local.py --year 2025

    # Multiple years
    python bah_rates_local.py --year 2023,2024,2025

    # Custom output dir
    python bah_rates_local.py --output-dir ./data
"""

import argparse
import os
import subprocess
from datetime import datetime, timezone


REFERER = "https://www.travel.dod.mil/Allowances/Basic-Allowance-for-Housing/BAH-Rate-Lookup/"
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/120.0.0.0 Safari/537.36"
)

ALL_RATES_BASE = (
    "https://www.travel.dod.mil/Portals/119/Documents/BAH/"
    "BAH_Rates_All_Locations_All_Pay_Grades/PDF-Excel"
)
NON_LOCALITY_BASE = (
    "https://www.travel.dod.mil/Portals/119/Documents/BAH/"
    "PDF_Non-Locality-BAH-Rates"
)


def log(level: str, rule: str, detail: str):
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] [{level.upper():7s}] {rule}: {detail}")


def _curl_headers() -> list:
    """Browser-like headers required to bypass DoD's Akamai protection."""
    return [
        "-A", USER_AGENT,
        "-H", "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "-H", "Accept-Language: en-US,en;q=0.9",
        "-H", "Accept-Encoding: gzip, deflate, br",
        "-H", f"Referer: {REFERER}",
        "-H", "Sec-Fetch-Dest: document",
        "-H", "Sec-Fetch-Mode: navigate",
        "-H", "Sec-Fetch-Site: same-origin",
        "-H", "Upgrade-Insecure-Requests: 1",
    ]


def url_exists(url: str) -> bool:
    """Check whether a URL is accessible (HTTP 200)."""
    result = subprocess.run(
        ["curl", "-sL", "--compressed", "-o", os.devnull, "-w", "%{http_code}",
         *_curl_headers(), url],
        capture_output=True, text=True,
    )
    return result.stdout.strip() == "200"


def download(url: str, dest_path: str) -> bool:
    """Download a single file via curl. Returns True on success."""
    log("info", "download", f"fetching {url}")
    result = subprocess.run(
        ["curl", "-sL", "--compressed", "-o", dest_path, "-w", "%{http_code}",
         *_curl_headers(), url],
        capture_output=True, text=True,
    )
    code = result.stdout.strip()
    if code != "200":
        if os.path.exists(dest_path):
            os.remove(dest_path)
        log("failed", "download", f"HTTP {code} for {url}")
        return False
    log("passed", "download", f"saved to {dest_path}")
    return True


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


def fetch_year(year: int, output_dir: str) -> list:
    """Download both files for a given year. Returns list of local paths saved."""
    saved = []

    # All BAH rates
    url, found_year = find_all_rates_url(year)
    if url:
        if found_year != year:
            log("info", "all_rates",
                f"{year} not published yet — falling back to {found_year}")
        ext = os.path.splitext(url)[1]
        dest = os.path.join(output_dir, f"{found_year}_BAH_Rates{ext}")
        if download(url, dest):
            saved.append(dest)
    else:
        log("warning", "all_rates", f"no 'All BAH Rates' file found for {year}")

    # Non-locality rates
    url, found_year = find_non_locality_url(year)
    if url:
        if found_year != year:
            log("info", "non_locality",
                f"{year} not published yet — falling back to {found_year}")
        filename = url.rsplit("/", 1)[-1]
        dest = os.path.join(output_dir, filename)
        if download(url, dest):
            saved.append(dest)
    else:
        log("warning", "non_locality", f"no 'Non-Locality BAH Rates' file found for {year}")

    return saved


def main():
    parser = argparse.ArgumentParser(
        description="Download BAH rate reference files from DoD travel site")
    parser.add_argument("--year", default=str(datetime.now().year),
                        help="Year(s) to download (default: current year)")
    parser.add_argument("--output-dir", default="./output/bah",
                        help="Directory to save the files (default: ./output/bah)")
    args = parser.parse_args()

    years = [int(y.strip()) for y in args.year.split(",")]
    os.makedirs(args.output_dir, exist_ok=True)

    all_saved = []
    for year in years:
        log("info", "year_start", f"processing year {year}")
        saved = fetch_year(year, args.output_dir)
        all_saved.extend(saved)

    if not all_saved:
        raise RuntimeError("no files were downloaded")

    log("info", "summary", f"downloaded {len(all_saved)} file(s)")


if __name__ == "__main__":
    main()
