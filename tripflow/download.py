"""Fetch a dataset's raw files into the landing zone, using the URLs in its spec.

Existing files are skipped, so downloads can be re-run to fill gaps. A month the
publisher has not released yet is reported and skipped, not treated as an error.
"""

from __future__ import annotations

import os
import shutil
import urllib.error
import urllib.request
from dataclasses import dataclass
from pathlib import Path

from tripflow.dataset import DatasetSpec

USER_AGENT = "tripflow-downloader/1.0"


@dataclass(frozen=True)
class DownloadResult:
    target: str
    status: str  # downloaded | exists | unavailable

    def __str__(self) -> str:
        return f"{Path(self.target).name:<40} {self.status}"


def fetch(url: str, dest: Path, *, force: bool = False, timeout: int = 60) -> str:
    if dest.exists() and dest.stat().st_size > 0 and not force:
        return "exists"
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp = dest.with_name(dest.name + ".part")
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response, open(tmp, "wb") as out:
            shutil.copyfileobj(response, out, 64 * 1024)
    except urllib.error.HTTPError as err:
        tmp.unlink(missing_ok=True)
        if err.code in (403, 404):
            return "unavailable"
        raise
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    os.replace(tmp, dest)
    size = dest.stat().st_size
    return f"downloaded {size / 1e6:.1f} MB" if size >= 1e5 else f"downloaded {size / 1e3:.1f} KB"


def download_dataset(
    spec: DatasetSpec,
    landing_dir: str,
    months: list[str],
    *,
    sources: list[str] | None = None,
    force: bool = False,
) -> list[DownloadResult]:
    root = Path(landing_dir)
    results = []
    if spec.zones.url:
        dest = root / spec.zones.file
        results.append(DownloadResult(str(dest), fetch(spec.zones.url, dest, force=force)))
    for name, source in spec.sources.items():
        if sources and name not in sources:
            continue
        if not source.url:
            continue
        for month in months:
            dest = root / source.file_for(month)
            results.append(DownloadResult(str(dest), fetch(source.url_for(month), dest, force=force)))
    return results
