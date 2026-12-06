"""Download the UCI Beijing Multi-Site Air Quality dataset into data/raw.

The UCI archive is a zip that contains another zip
(PRSA2017_Data_20130301-20170228.zip) holding the 12 station CSVs.
Only files matching PRSA_Data_*_20130301-20170228.csv are extracted,
flattened into --raw-dir.

Usage:
    python download_data.py                    # -> ../data/raw
    python download_data.py --force            # re-download even if files exist
"""

from __future__ import annotations

import argparse
import fnmatch
import io
import logging
import sys
import urllib.request
import zipfile
from pathlib import Path, PurePosixPath

log = logging.getLogger("download_data")

DATASET_URL = "https://archive.ics.uci.edu/static/public/501/beijing+multi+site+air+quality+data.zip"
CSV_PATTERN = "PRSA_Data_*_20130301-20170228.csv"
EXPECTED_FILE_COUNT = 12
MAX_ZIP_DEPTH = 2


def download(url: str, timeout: float = 60.0) -> bytes:
    log.info("Indiriliyor: %s", url)
    request = urllib.request.Request(url, headers={"User-Agent": "air-quality-bigdata/1.0"})
    with urllib.request.urlopen(request, timeout=timeout) as response:
        data = response.read()
    log.info("Indirildi: %.1f MB", len(data) / 1e6)
    return data


def extract_csvs(zip_bytes: bytes, raw_dir: Path, depth: int = 0) -> list[Path]:
    """Extract matching CSVs (searching nested zips) into raw_dir; return written paths."""
    written: list[Path] = []
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as zf:
        for info in zf.infolist():
            if info.is_dir():
                continue
            name = PurePosixPath(info.filename).name  # flatten; ignore any folder/../ parts
            if fnmatch.fnmatch(name, CSV_PATTERN):
                target = raw_dir / name
                target.write_bytes(zf.read(info))
                written.append(target)
            elif name.lower().endswith(".zip") and depth < MAX_ZIP_DEPTH:
                written.extend(extract_csvs(zf.read(info), raw_dir, depth + 1))
    return written


def existing_csvs(raw_dir: Path) -> list[Path]:
    return sorted(raw_dir.glob(CSV_PATTERN))


def run(raw_dir: Path, url: str = DATASET_URL, force: bool = False) -> list[Path]:
    raw_dir.mkdir(parents=True, exist_ok=True)
    present = existing_csvs(raw_dir)
    if len(present) == EXPECTED_FILE_COUNT and not force:
        log.info("%s icinde %d CSV zaten var, indirme atlandi (--force ile yeniden indirilir)", raw_dir, len(present))
        return present

    written = extract_csvs(download(url), raw_dir)
    files = existing_csvs(raw_dir)
    if len(files) != EXPECTED_FILE_COUNT:
        raise RuntimeError(
            f"{EXPECTED_FILE_COUNT} CSV bekleniyordu, {len(files)} bulundu. "
            "UCI arsivinin yapisi degismis olabilir; veriyi elle indirip data/raw'a koyun."
        )
    log.info("%d CSV yazildi: %s", len(written), raw_dir)
    return files


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="UCI Beijing Air Quality veri setini indir")
    parser.add_argument("--raw-dir", type=Path, default=Path(__file__).resolve().parent.parent / "data" / "raw")
    parser.add_argument("--url", default=DATASET_URL)
    parser.add_argument("--force", action="store_true", help="dosyalar varsa da yeniden indir")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    try:
        run(args.raw_dir, args.url, args.force)
    except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
        log.error("Indirme basarisiz: %s", exc)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
