"""Tests for the ingestion script, using a small fake BTS zip (no network)."""

import csv
import zipfile
from pathlib import Path

import duckdb
import pytest

from ingestion.download_bts import ZIP_NAME, main, month_range, read_manifest

# A few real BTS column names, and rows ending in a trailing comma like the real files.
SAMPLE_CSV = (
    '"Year","Month","FlightDate","Reporting_Airline","Flight_Number_Reporting_Airline",'
    '"OriginAirportID","Origin","OriginCityName","Dest","CRSDepTime","DepTime","DepDelay",'
    '"ArrDelay","Cancelled","CancellationCode","Diverted",\n'
    '2024,1,2024-01-01,"AA","100",12478,"JFK","New York, NY","LAX","0755","0802",7.00,'
    '-3.00,0.00,"",0.00,\n'
    '2024,1,2024-01-01,"DL","200",13930,"ORD","Chicago, IL","ATL","2359","",,,1.00,"B",0.00,\n'
    '2024,1,2024-01-02,"UA","300",11298,"DFW","Dallas/Fort Worth, TX","SFO","2400","0010",'
    '10.00,,0.00,"",1.00,\n'
)


def make_zip(folder: Path, year: int, month: int, body: str = SAMPLE_CSV) -> Path:
    path = folder / ZIP_NAME.format(year=year, month=month)
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(f"On_Time_Reporting_Carrier_On_Time_Performance_(1987_present)_{year}_{month}.csv", body)
        zf.writestr("readme.html", "<html></html>")
    return path


def test_month_range_crosses_year():
    assert month_range("2023-11", "2024-02") == [(2023, 11), (2023, 12), (2024, 1), (2024, 2)]


def test_month_range_rejects_backwards():
    with pytest.raises(ValueError):
        month_range("2024-02", "2024-01")


def test_load_writes_parquet_and_manifest(tmp_path):
    zips, data = tmp_path / "zips", tmp_path / "data"
    zips.mkdir()
    make_zip(zips, 2024, 1)

    assert main(["--start", "2024-01", "--end", "2024-01",
                 "--from-dir", str(zips), "--data-dir", str(data)]) == 0

    parquet = data / "raw" / "flights" / "2024" / "01" / "flights.parquet"
    con = duckdb.connect()
    cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM '{parquet}'").fetchall()]
    # trailing empty column is dropped, lineage columns are added
    assert not any(c.startswith("column") for c in cols)
    assert {"_source_file", "_file_sha256", "_loaded_at"} <= set(cols)
    # everything stays text, values untouched (cleaning happens in dbt)
    row = con.execute(
        f"SELECT CRSDepTime, OriginCityName, DepDelay FROM '{parquet}' WHERE Reporting_Airline = 'AA'"
    ).fetchone()
    assert row == ("0755", "New York, NY", "7.00")
    assert con.execute(f"SELECT count(*) FROM '{parquet}'").fetchone()[0] == 3

    manifest = read_manifest(data / "raw" / "manifest.csv")
    assert manifest[(2024, 1)]["rows"] == "3"


def test_rerun_is_skipped_and_changed_file_is_reloaded(tmp_path, capsys):
    zips, data = tmp_path / "zips", tmp_path / "data"
    zips.mkdir()
    make_zip(zips, 2024, 1)
    args = ["--start", "2024-01", "--end", "2024-01", "--from-dir", str(zips), "--data-dir", str(data)]

    main(args)
    main(args)
    assert "skipped" in capsys.readouterr().out

    # BTS re-publishes a month with one extra row: it must be reloaded
    lines = SAMPLE_CSV.splitlines(keepends=True)
    make_zip(zips, 2024, 1, body=SAMPLE_CSV + lines[1])
    main(args)
    assert "reloaded" in capsys.readouterr().out
    assert read_manifest(data / "raw" / "manifest.csv")[(2024, 1)]["rows"] == "4"


def test_missing_month_fails_without_stopping_others(tmp_path):
    zips, data = tmp_path / "zips", tmp_path / "data"
    zips.mkdir()
    make_zip(zips, 2024, 2)  # January is missing
    code = main(["--start", "2024-01", "--end", "2024-02",
                 "--from-dir", str(zips), "--data-dir", str(data)])
    assert code == 1
    assert (2024, 2) in read_manifest(data / "raw" / "manifest.csv")
