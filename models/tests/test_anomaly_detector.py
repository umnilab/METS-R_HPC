"""Anomaly detection on simulator time series, with the optional adtk package."""
import importlib.util
import unittest
import warnings


@unittest.skipUnless(importlib.util.find_spec("adtk") and importlib.util.find_spec("sklearn"),
                     "Requires adtk and scikit-learn")
class AnomalyDetectorTests(unittest.TestCase):
    scheme = {"timestamp": "datetime64", "speed": "float64", "flow": "float64"}

    def rows(self, start, count):
        """Hourly records with a daily pattern and a small, repeatable disturbance."""
        import numpy as np
        import pandas as pd

        hours = np.arange(start, start + count)
        disturbance = np.random.default_rng(start).normal(0, 0.05, (2, count))
        daily = np.sin(2 * np.pi * hours / 24)
        return {
            "timestamp": list(pd.Timestamp("2026-01-01") + pd.to_timedelta(hours, unit="h")),
            "speed": list(10 + daily + disturbance[0]),
            "flow": list(20 + 2 * daily + disturbance[1]),
        }

    def detect(self, detector, data):
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            results = detector.detect_anomaly(data)
        return results, [str(item.message) for item in caught if "was skipped" in str(item.message)]

    def test_every_method_covers_the_new_records(self):
        from models.AnomalyDetector import AnomalyDetector

        detector = AnomalyDetector(self.scheme)
        detector.add_history_data(self.rows(0, 30 * 24))
        new = self.rows(30 * 24, 24)
        new["speed"][12] += 5.0
        results, skipped = self.detect(detector, new)
        self.assertEqual(skipped, [])
        self.assertEqual(len(results), 12)
        for name, result in results.items():
            with self.subTest(method=name):
                self.assertEqual(list(result.index), new["timestamp"])
        speed_flags = results["QuantileAD"]["speed"]
        self.assertTrue(speed_flags.iloc[12])
        self.assertTrue(results["RegressionAD"].iloc[12])

    def test_unsuitable_methods_are_named_and_the_others_still_run(self):
        from models.AnomalyDetector import AnomalyDetector

        results, skipped = self.detect(AnomalyDetector(self.scheme), self.rows(0, 40))
        self.assertIn("ThresholdAD", results)
        self.assertIn("QuantileAD", results)
        self.assertTrue(skipped)
        self.assertEqual(len(results) + len(skipped), 12)

    def test_history_keeps_the_newest_records(self):
        from models.AnomalyDetector import AnomalyDetector

        detector = AnomalyDetector(self.scheme, size=48)
        detector.add_history_data(self.rows(0, 40))
        detector.add_history_data(self.rows(40, 20))
        self.assertEqual(len(detector.historical_data), 48)
        self.assertEqual(detector.historical_data.index[-1], self.rows(59, 1)["timestamp"][0])


if __name__ == "__main__":
    unittest.main()
