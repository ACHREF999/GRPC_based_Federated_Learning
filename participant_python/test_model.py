"""Unit tests for participant_python/model.py (mirror participant_node/model.test.js)."""
import math
import os
import tempfile
import unittest

from model import load_dataset, train


class CsvTests(unittest.TestCase):
    def write(self, contents):
        handle = tempfile.NamedTemporaryFile("w", suffix=".csv", delete=False, encoding="utf-8", newline="")
        handle.write(contents)
        handle.close()
        self.addCleanup(os.unlink, handle.name)
        return handle.name

    def test_feature_order_quoted_headers_bom_and_target(self):
        filename = self.write('﻿"feature,b",target,feature_a\r\n2,5,1\r\n\r\n4,9,3\r\n')
        self.assertEqual(load_dataset(filename, "target"),
                         (["feature,b", "feature_a"], [[2, 1], [4, 3]], [5, 9]))

    def test_rejects_bad_headers_targets_empty_data_and_cells(self):
        for contents in ["", "x,x,y\n1,2,3", ",y\n1,2", "x,z\n1,2", "x,y\n", "y\n1",
                         "x,y\n,1", "x,y\nno,1", "x,y\nInfinity,1", "x,y\n1,NaN", "x,y\n1,2,3"]:
            with self.subTest(contents=contents), self.assertRaises(ValueError):
                load_dataset(self.write(contents), "y")


class TrainingTests(unittest.TestCase):
    def test_one_epoch_matches_hand_calculated_gradients(self):
        weights, bias, loss = train(["x"], [[1], [2]], [3, 5], [0], 0, 0.1, 1)
        self.assertAlmostEqual(weights[0], 1.3, places=12)
        self.assertAlmostEqual(bias, 0.8, places=12)
        self.assertAlmostEqual(loss, 1.685, places=12)

    def test_converges_and_starts_from_supplied_model(self):
        start = [0.0]
        first = train(["x"], [[-1], [0], [1]], [-1, 1, 3], start, 0, 0.1, 200)
        second = train(["x"], [[-1], [0], [1]], [-1, 1, 3], start, 0, 0.1, 200)
        self.assertAlmostEqual(first[0][0], 2, places=8)
        self.assertAlmostEqual(first[1], 1, places=8)
        self.assertLess(first[2], 1e-16)
        self.assertEqual(first, second)
        self.assertEqual(start, [0.0])

    def test_rejects_invalid_model_and_divergence(self):
        valid = dict(weights=[0], bias=0, lr=0.1, epochs=1)
        for override in [{"weights": []}, {"weights": [math.nan]}, {"bias": math.inf},
                         {"lr": 0}, {"lr": math.inf}, {"epochs": 0}, {"epochs": 1.5}, {"lr": 1e308}]:
            params = {**valid, **override}
            with self.subTest(override=override), self.assertRaises(ValueError):
                train(["x"], [[2]], [5], params["weights"], params["bias"], params["lr"], params["epochs"])

    def test_heartbeat_failure_interrupts_training(self):
        def heartbeat():
            raise RuntimeError("Coordinator unavailable")
        with self.assertRaisesRegex(RuntimeError, "Coordinator unavailable"):
            train(["x"], [[1]], [3], [0], 0, 0.1, 2, heartbeat)


if __name__ == "__main__":
    unittest.main()
