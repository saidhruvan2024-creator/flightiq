"""Download BTS on-time performance files and land them as raw Parquet.

Each month is one zip from the BTS "PREZIP" folder. For every month the script:
  1. downloads the zip (or reads it from --from-dir if you downloaded it by hand),
  2. records its SHA-256 hash in data/raw/manifest.csv,
  3. skips the month if the same file was already loaded (idempotent re-runs),
  4. converts the CSV inside to Parquet with every column kept as text.

Raw data is kept as text on purpose: typing and cleaning happen later in dbt,
so nothing is lost or silently changed at load time.

Usage:
    python -m ingestion.download_bts --start 2024-01 --end 2024-03
    python -m ingestion.download_bts --start 2024-01 --end 2024-01 --from-dir ~/Downloads
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import shutil
import sys
import tempfile
import time
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import requests

BTS_URL = (
    "https://transtats.bts.gov/PREZIP/"
    "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
)
ZIP_NAME = "On_Time_Reporting_Carrier_On_Time_Performance_1987_present_{year}_{month}.zip"
MANIFEST_FIELDS = [
    "year", "month", "source", "sha256", "zip_bytes", "rows", "parquet_path", "loaded_at",
]
USER_AGENT = "Mozilla/5.0 (FlightIQ portfolio project; data ingestion script)"


def month_range(start: str, end: str) -> list[tuple[int, int]]:
    """Return (year, month) pairs from 'YYYY-MM' to 'YYYY-MM' inclusive."""
    sy, sm = (int(x) for x in start.split("-"))
    ey, em = (int(x) for x in end.split("-"))
    if (sy, sm) > (ey, em):
        raise ValueError(f"start {start} is after end {end}")
    months = []
    y, m = sy, sm
    while (y, m) <= (ey, em):
        months.append((y, m))
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def read_manifest(path: Path) -> dict[tuple[int, int], dict]:
    if not path.exists():
        return {}
    with path.open(newline="") as f:
        return {(int(r["year"]), int(r["month"])): r for r in csv.DictReader(f)}


def write_manifest(path: Path, rows: dict[tuple[int, int], dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    with tmp.open("w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=MANIFEST_FIELDS)
        writer.writeheader()
        for key in sorted(rows):
            writer.writerow(rows[key])
    tmp.replace(path)


def download(url: str, dest: Path, retries: int = 4) -> None:
    """Stream a file to disk, retrying with backoff (the BTS site is flaky)."""
    for attempt in range(1, retries + 1):
        try:
            with requests.get(url, stream=True, timeout=120,
                              headers={"User-Agent": USER_AGENT}) as r:
                r.raise_for_status()
                with dest.open("wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            return
        except requests.RequestException as exc:
            if attempt == retries:
                raise
            wait = 2 ** attempt
            print(f"  download failed ({exc}); retrying in {wait}s", file=sys.stderr)
            time.sleep(wait)


def zip_to_parquet(zip_path: Path, parquet_path: Path, source: str, sha: str) -> int:
    """Convert the CSV inside a BTS zip to Parquet. Returns the row count."""
    with zipfile.ZipFile(zip_path) as zf:
        csv_names = [n for n in zf.namelist() if n.lower().endswith(".csv")]
        if len(csv_names) != 1:
            raise ValueError(f"expected one CSV in {zip_path.name}, found {csv_names}")
        with tempfile.TemporaryDirectory() as tmp:
            csv_path = Path(zf.extract(csv_names[0], tmp))
            con = duckdb.connect()
            con.execute(
                "CREATE TABLE raw AS SELECT * FROM read_csv(?, header = true, "
                "all_varchar = true, quote = '\"')",
                [str(csv_path)],
            )
            # BTS rows end with a trailing comma, which creates an empty unnamed
            # column (DuckDB calls it column###). Drop any such column.
            cols = [r[0] for r in con.execute("DESCRIBE raw").fetchall()]
            keep = [c for c in cols if not (c.startswith("column") and c[6:].isdigit())]
            select = ", ".join(f'"{c}"' for c in keep)
            parquet_path.parent.mkdir(parents=True, exist_ok=True)
            con.execute(
                f"COPY (SELECT {select}, ? AS _source_file, ? AS _file_sha256, "
                f"current_timestamp AS _loaded_at FROM raw) "
                f"TO '{parquet_path.as_posix()}' (FORMAT parquet, COMPRESSION zstd)",
                [source, sha],
            )
            rows = con.execute("SELECT count(*) FROM raw").fetchone()[0]
            con.close()
    return rows


def load_month(year: int, month: int, data_dir: Path, manifest: dict,
               from_dir: Path | None = None, force: bool = False) -> str:
    """Load one month. Returns 'loaded', 'reloaded' or 'skipped'."""
    name = ZIP_NAME.format(year=year, month=month)
    parquet_path = data_dir / "raw" / "flights" / f"{year}" / f"{month:02d}" / "flights.parquet"
    with tempfile.TemporaryDirectory() as tmp:
        if from_dir is not None:
            src = from_dir / name
            if not src.exists():
                raise FileNotFoundError(f"{src} not found")
            zip_path = Path(tmp) / name
            shutil.copy(src, zip_path)
            source = str(src)
        else:
            url = BTS_URL.format(year=year, month=month)
            zip_path = Path(tmp) / name
            print(f"  downloading {url}")
            download(url, zip_path)
            source = url

        sha = sha256_of(zip_path)
        previous = manifest.get((year, month))
        if previous and previous["sha256"] == sha and parquet_path.exists() and not force:
            return "skipped"

        rows = zip_to_parquet(zip_path, parquet_path, source, sha)
        manifest[(year, month)] = {
            "year": year, "month": month, "source": source, "sha256": sha,
            "zip_bytes": zip_path.stat().st_size, "rows": rows,
            "parquet_path": parquet_path.relative_to(data_dir).as_posix(),
            "loaded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        }
        return "reloaded" if previous else "loaded"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--start", required=True, help="first month, YYYY-MM")
    parser.add_argument("--end", required=True, help="last month, YYYY-MM")
    parser.add_argument("--data-dir", default="data", type=Path)
    parser.add_argument("--from-dir", type=Path, default=None,
                        help="read zips you downloaded by hand instead of downloading")
    parser.add_argument("--force", action="store_true", help="reload even if unchanged")
    args = parser.parse_args(argv)

    manifest_path = args.data_dir / "raw" / "manifest.csv"
    manifest = read_manifest(manifest_path)
    failures = 0
    for year, month in month_range(args.start, args.end):
        print(f"{year}-{month:02d}")
        try:
            status = load_month(year, month, args.data_dir, manifest,
                                from_dir=args.from_dir, force=args.force)
            rows = manifest[(year, month)]["rows"]
            print(f"  {status} ({rows} rows)")
        except Exception as exc:  # keep going; report at the end
            failures += 1
            print(f"  FAILED: {exc}", file=sys.stderr)
        write_manifest(manifest_path, manifest)  # save progress after every month
    if failures:
        print(f"{failures} month(s) failed; re-run to retry them", file=sys.stderr)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
