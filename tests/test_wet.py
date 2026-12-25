"""Work out the wet paint numbers a second way, straight from the reports."""

import json
import unittest
from pathlib import Path

from wet import build

ROOT = Path(__file__).resolve().parents[1]
ADDED = json.loads((ROOT / "wet/reports.json").read_text(encoding="utf-8"))["added"]


def week(end, today):
    """The total for the week ending on one day, using only reports in by another."""
    limit = min(today, end + 56)
    return sum(
        count
        for day in range(end - 6, end + 1)
        for late, count in enumerate(ADDED[day])
        if day + late <= limit
    )


class WetPaintTests(unittest.TestCase):
    def test_the_chart_misled_on_492_of_608_rising_days(self):
        rising = fooled = 0
        miss = []
        for day in range(120, len(ADDED) - 56):
            now, before = week(day, day), week(day - 7, day)
            end, end_before = week(day, day + 56), week(day - 7, day + 49)
            miss.append(abs(now / end - 1))
            if end > end_before:
                rising += 1
                fooled += now <= before
        self.assertEqual((rising, fooled), (608, 492))
        self.assertEqual(round(100 * sum(miss) / len(miss)), 34)

    def test_the_committed_page_is_current(self):
        page = (ROOT / "wet/index.html").read_text(encoding="utf-8")
        self.assertEqual(page, build.page())


if __name__ == "__main__":
    unittest.main()
