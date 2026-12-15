"""Download NYC TLC trip records and the zone lookup into the landing zone.

Standard library only, so it runs on the host with any Python 3.9+:

    python scripts/download_tlc.py --start 2024-01 --end 2024-03
    python scripts/download_tlc.py --services yellow green --start 2023-01 --end 2024-12

Files that already exist are skipped, so the script can be re-run to fill gaps.
Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
import urllib.error
import urllib.request
from pathlib import Path

BASE_URL = "https://d37ci6vzurychx.cloudfront.net"
ZONES_URL = f"{BASE_URL}/misc/taxi_zone_lookup.csv"
SERVICES = ("yellow", "green")
DEFAULT_DEST = Path(__file__).resolve().parents[1] / "data" / "landing" / "tlc"


def months_between(start: str, end: str) -> list[str]:
    y, m = map(int, start.split("-"))
    end_y, end_m = map(int, end.split("-"))
    months = []
    while (y, m) <= (end_y, end_m):
        months.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def download(url: str, dest: Path, force: bool = False) -> str:
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return "exists"
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_suffix(dest.suffix + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": "tlc-downloader/1.0"})
    try:
        with urllib.request.urlopen(request, timeout=60) as response, open(tmp, "wb") as out:
            shutil.copyfileobj(response, out, 64 * 1024)
    except urllib.error.HTTPError as err:
        tmp.unlink(missing_ok=True)
        if err.code in (403, 404):
            return "not published"
        raise
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, dest)
    size = dest.stat().st_size
    return f"{size / 1e6:.1f} MB" if size >= 1e5 else f"{size / 1e3:.1f} KB"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--services", nargs="+", choices=SERVICES, default=list(SERVICES))
    parser.add_argument("--start", default="2024-01", help="first month, YYYY-MM")
    parser.add_argument("--end", default="2024-03", help="last month, YYYY-MM")
    parser.add_argument("--dest", type=Path, default=DEFAULT_DEST)
    parser.add_argument("--force", action="store_true", help="download again even if present")
    args = parser.parse_args()

    print(f"zones  -> {download(ZONES_URL, args.dest / 'zones' / 'taxi_zone_lookup.csv', args.force)}")
    for service in args.services:
        for month in months_between(args.start, args.end):
            name = f"{service}_tripdata_{month}.parquet"
            status = download(f"{BASE_URL}/trip-data/{name}", args.dest / service / name, args.force)
            print(f"{name:<36} {status}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
