"""
Rebuild a camper master sheet (CSV) from a Bunk Snapshot report (.xlsx).

The Analytics tab accepts a Bunk Snapshot directly as the last season file and converts it
the same way; this script is for doing it by hand (for example to load a past season into
Utilities). The result carries name, bunk, weeks 1 to 8, days, age and grade. Extended care
times and drivers are not in the report, so those columns are left blank.

Usage:
    python tools/snapshot_to_master.py "Bunk_Snapshot_08182026.xlsx" "master 2026.csv"
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from analytics import snapshot_to_master_rows  # noqa: E402


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    import csv
    with open(sys.argv[1], "rb") as f:
        rows, warnings = snapshot_to_master_rows(f.read())
    with open(sys.argv[2], "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(rows)
    print(f"wrote {len(rows) - 1} campers to {sys.argv[2]}")
    for w in warnings:
        print("warning:", w)


if __name__ == "__main__":
    main()
