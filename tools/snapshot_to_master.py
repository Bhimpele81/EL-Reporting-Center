"""
Rebuild a camper master sheet (CSV) from a Bunk Snapshot report (.xlsx).

Use when the original master export for a past season is gone but a Bunk Snapshot
report from that season still exists (the app keeps the ten most recent reports).
The result loads anywhere a master does, including the Analytics tab's last season
slot. It carries name, bunk, weeks 1 to 8, days, age and grade. Extended care times
and drivers are not in the report, so those columns are left blank.

Usage:
    python tools/snapshot_to_master.py "Bunk_Snapshot_08182026.xlsx" "master 2026.csv"
"""
import csv
import re
import sys

from openpyxl import load_workbook

HEADER = ["#", "Last", "First", "Bunk", "Session", "Age", "Grade",
          "Monday", "Tuesday", "Wednesday", "Thursday", "Friday",
          "Enrollment extra names", "Driver"]


def convert(xlsx_path: str) -> tuple:
    """Return (rows, warnings). rows includes the header."""
    wb = load_workbook(xlsx_path, read_only=True, data_only=True)
    ws = wb["Report"] if "Report" in wb.sheetnames else wb.worksheets[0]
    out, warnings = [HEADER], []
    bunk = ""
    n = 0
    for raw in ws.iter_rows(values_only=True):
        r = list(raw) + [None] * (16 - len(raw))
        first = r[0]
        if first is None or str(first).strip() == "":
            continue
        label = str(first).strip()
        if label == "Child":
            continue                        # column header row of a bunk block
        if label.startswith("Total:"):
            continue                        # bunk total row
        week_cells = r[1:9]
        if all(c is None for c in week_cells):
            bunk = label                    # bunk banner row
            continue
        if not all(c in (0, 1, 0.0, 1.0, None) for c in week_cells):
            warnings.append(f"skipped unexpected row: {r[:4]}")
            continue
        weeks = [int(c or 0) for c in week_cells]
        session = ", ".join(f"Week {i + 1}" for i, w in enumerate(weeks) if w)
        days = [("Yes" if r[9 + i] else "No") for i in range(5)]
        if "," in label:
            last, firstname = [x.strip() for x in label.split(",", 1)]
        else:
            parts = label.split()
            last, firstname = (parts[-1], " ".join(parts[:-1])) if len(parts) > 1 else (label, "")
            warnings.append(f"name without a comma, split as Last='{last}' First='{firstname}'")
        age = r[14]
        grade = r[15]
        age_s = "" if age is None else (str(int(age)) if isinstance(age, float) and age.is_integer() else str(age))
        grade_s = "" if grade is None else (str(int(grade)) if isinstance(grade, float) and grade.is_integer() else str(grade))
        n += 1
        out.append([str(n), last, firstname, bunk, session, age_s, grade_s] + days + ["", ""])
    return out, warnings


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    rows, warnings = convert(sys.argv[1])
    with open(sys.argv[2], "w", newline="", encoding="utf-8") as f:
        csv.writer(f).writerows(rows)
    print(f"wrote {len(rows) - 1} campers to {sys.argv[2]}")
    for w in warnings:
        print("warning:", w)


if __name__ == "__main__":
    main()
