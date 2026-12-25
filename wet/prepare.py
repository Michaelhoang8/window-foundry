"""Cut the hospital reports down to what the page needs.

    python -m wet.prepare COVID-19_hospitalizations.csv

The file is data-truth/COVID-19/COVID-19_hospitalizations.csv from
github.com/KITmetricslab/hospitalization-nowcast-hub, built from the Robert Koch
Institute's daily archive (CC BY 4.0). Each row is one day in Germany, and each column
is how many more people were added to it one, two, three days later.
"""

import csv
import json
import sys
from datetime import date, timedelta
from pathlib import Path

HERE = Path(__file__).resolve().parent
DELAYS = 63  # a week of days, each followed for eight weeks


def main(path):
    with open(path, encoding="utf-8", newline="") as file:
        rows = sorted(r for r in csv.reader(file) if r[1] == "DE" and r[2] == "00+")
    first = date.fromisoformat(rows[0][0])
    added = []
    for i, row in enumerate(rows):
        if date.fromisoformat(row[0]) != first + timedelta(i):
            raise ValueError(f"missing day before {row[0]}")
        known = min(DELAYS, len(rows) - i)
        added.append([int(float(v)) if v not in ("", "NA") else 0 for v in row[3 : 3 + known]])
    text = json.dumps({"first": rows[0][0], "added": added}, separators=(",", ":"))
    (HERE / "reports.json").write_text(text + "\n", encoding="utf-8", newline="\n")


if __name__ == "__main__":
    main(sys.argv[1])
