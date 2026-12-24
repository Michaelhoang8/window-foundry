import copy
import unittest
from decimal import Decimal

from foundry.contract import settings, strict_json
from foundry.source import END, START, Catalog, decode_page, normalize, tenths


class SourceTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.catalog = Catalog()

    def test_publisher_selection_and_missing_slots(self):
        c = self.catalog
        self.assertEqual(len(c.records), 8777)
        self.assertEqual(c.quality["expected_hourly_slots"], 8784)
        self.assertEqual(len(c.quality["missing_hours"]), 7)
        self.assertIn("2024-02-21T19:00:00+00:00", c.quality["missing_hours"])
        self.assertEqual(min(x["time"] for x in c.records.values()), START)
        self.assertEqual(max(x["time"] for x in c.records.values()), END - 3600)

    def test_standard_local_time_is_not_dst_conversion(self):
        record = next(x for x in self.catalog.records.values() if x["utc"] == "2024-07-01T00:00:00")
        self.assertEqual(record["local"], "2024-06-30 17:00:00")
        self.assertEqual(record["time"], 1719792000)

    def test_exact_tenths_rejects_rounding_and_coercion(self):
        self.assertEqual(tenths(Decimal("-12.30")), -123)
        self.assertEqual(tenths(Decimal("0E-999999")), 0)
        self.assertIsNone(tenths(None))
        for item in [
            True,
            "1.2",
            Decimal("1.200000000000000000000000000001"),
            Decimal("1E-999999"),
            float("inf"),
            101,
        ]:
            with self.subTest(item=item), self.assertRaises(ValueError):
                tenths(item)

    def test_source_numeric_lexeme_is_checked_before_float_decoding(self):
        for value in ["1.0000000000000000001", "-12.3000000000000000000000000001"]:
            raw = ('{"features":[{"properties":{"TEMP":' + value + "}}]}").encode()
            with self.assertRaises(ValueError):
                decode_page(raw)
        self.assertEqual(
            decode_page(b'{"features":[{"properties":{"TEMP":-12.30}}]}')["features"][0][
                "properties"
            ]["TEMP"],
            -12.3,
        )

    def test_component_mismatch_nulls_and_flags_are_explicit(self):
        feature = copy.deepcopy(next(iter(self.catalog.features.values())))
        feature["properties"]["UTC_MONTH"] = 2
        with self.assertRaises(ValueError):
            normalize(feature)
        feature["properties"]["UTC_MONTH"] = 1
        # Authored quality fixture; not represented as a publisher observation.
        feature["properties"]["TEMP"] = None
        feature["properties"]["TEMP_FLAG"] = "M"
        value = normalize(feature)
        self.assertIsNone(value["temperature"])
        self.assertEqual(value["flag"], "M")

    def test_strict_json_and_settings(self):
        for raw in [
            b'{"a":1,"a":2}',
            b"NaN",
            b"1e999",
            b'"\\ud800"',
            b"[" * 30 + b"0" + b"]" * 30,
        ]:
            with self.subTest(raw=raw), self.assertRaises(ValueError):
                strict_json(raw)
        config = {
            "name": "Boundary",
            "scenario": "ordered",
            "window_hours": 6,
            "lateness_hours": 6,
            "disorder_hours": 2,
        }
        for field, value in [
            ("window_hours", True),
            ("scenario", []),
            ("lateness_hours", 25),
            ("name", "bad\nname"),
        ]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                settings({**config, field: value})


if __name__ == "__main__":
    unittest.main()
