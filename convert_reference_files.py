"""Convert aircraft.xml -> aircraft.csv (and airlines.xlsx -> airlines.csv if present).

Why: AWS Glue Crawlers and Athena have no reliable native support for these
two source formats in this class demo. Converting locally with Python is an
honest, documented engineering choice -- and it shows in the viva that you
understood each tool's limits instead of forcing a crawler to fail.

The ORIGINAL .xml/.xlsx files are still uploaded to S3 raw/ unchanged
(Bronze = source of truth). The CSV conversions are added alongside.

Usage: python convert_reference_files.py   (from project folder)
       python convert_reference_files.py --extra-dir path/to/generated/landing
"""
import argparse
import csv
import sys
import xml.etree.ElementTree as ET
from pathlib import Path


def xml_to_csv(xml_path, csv_path):
    rows = []
    for rec in ET.parse(xml_path).getroot().iter("record"):
        rows.append({c.tag: (c.text or "").strip() for c in rec})
    if not rows:
        print(f"  {xml_path}: no records found, skipped")
        return
    fields = list(rows[0].keys())
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)
    print(f"  {xml_path} -> {csv_path} ({len(rows)} rows, fields={fields})")


def json_array_to_ndjson(json_path, ndjson_path):
    """airports.json is a pretty-printed JSON *array*. Athena's JsonSerDe and
    Glue Crawlers expect one JSON object per line (NDJSON/JSONL). Convert it."""
    import json as _json
    data = _json.loads(json_path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        print(f"  {json_path}: not a JSON array, skipped")
        return
    ndjson_path.parent.mkdir(parents=True, exist_ok=True)
    with open(ndjson_path, "w", encoding="utf-8") as f:
        for row in data:
            f.write(_json.dumps(row) + "\n")
    print(f"  {json_path} -> {ndjson_path} ({len(data)} lines). "
          "Upload the .jsonl to raw/airports_jsonl/ (table airports_raw).")


def xlsx_to_csv(xlsx_path, csv_path):
    try:
        import pandas as pd
    except ImportError:
        print(f"  {xlsx_path}: pandas not installed (pip install pandas openpyxl) -- skipped")
        print(f"  Fallback in PyCharm: open the .xlsx, Save As .csv, upload the .csv.")
        return
    df = pd.read_excel(xlsx_path)
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(csv_path, index=False)
    print(f"  {xlsx_path} -> {csv_path} ({len(df)} rows)")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--extra-dir", default=None,
                    help="optional folder with generated data (airlines.xlsx / aircraft.xml)")
    args = ap.parse_args()
    here = Path(__file__).resolve().parent

    targets = [here / "sample_data"]
    if args.extra_dir:
        targets.append(Path(args.extra_dir))

    for base in targets:
        json_in = base / "airports" / "airports.json"
        if json_in.exists():
            json_array_to_ndjson(json_in, base / "airports" / "airports.jsonl")
        xml_in = base / "aircraft" / "aircraft.xml"
        if xml_in.exists():
            xml_to_csv(xml_in, base / "aircraft" / "aircraft.csv")
        xlsx_in = base / "airlines" / "airlines.xlsx"
        if xlsx_in.exists():
            xlsx_to_csv(xlsx_in, base / "airlines" / "airlines.csv")
    print("Done. Now upload both the originals AND the converted copies to S3:")
    print("  raw/airports/airports.json          (Bronze, untouched)")
    print("  raw/airports_jsonl/airports.jsonl   (table airports_raw)")
    print("  raw/aircraft/aircraft.xml           (Bronze, untouched)")
    print("  raw/aircraft_csv/aircraft.csv       (table aircraft_raw)")
    print("Easiest: python upload_to_s3.py --bucket YOUR_BUCKET")


if __name__ == "__main__":
    main()
