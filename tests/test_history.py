import runpy
import unittest
from pathlib import Path

from temporal_state_engine import History


def write(event_id, at, on):
    return {
        "operation_id": event_id,
        "event_id": event_id,
        "previous": None,
        "entity": "A",
        "at": at,
        "sequence": 0,
        "on": on,
    }


class HistoryTests(unittest.TestCase):
    def test_correction_example_preserves_explanations_and_skips_d(self):
        example = Path(__file__).resolve().parents[1] / "examples" / "correction.py"
        history = runpy.run_path(str(example))["corrected_history"]()
        day = 86_400_000_000
        for revision, start in ((1, 0), (2, 2 * day)):
            due = start + 5 * day
            waiting = history.state("B", 3 * day, revision)
            inactive = history.state("C", 3 * day, revision)
            # На четвертий день обидві сутності неактивні. Лише B очікує
            # на таймер, тому їхні повні стани відрізняються.
            self.assertEqual(waiting["signal"]["state"], "waiting")
            self.assertEqual(waiting["timer"]["due"], due)
            self.assertEqual(inactive["signal"]["state"], "off")
            self.assertIsNone(inactive["timer"])
            self.assertIsNone(history.query("B", 3 * day, revision).on_since)
            self.assertIsNone(history.query("C", 3 * day, revision).on_since)
            self.assertIsNone(history.query("C", 3 * day, revision).deadline)
            for name in "BC":
                self.assertEqual(history.intervals(name, revision), [(due, 9 * day)])
            step = next(s for s in history.trace("B", revision) if s["at"] == due)
            self.assertEqual(step["expired"]["armed"], start)
            self.assertEqual(step["transition"]["condition"], "due")
            self.assertTrue(history.verify_full(revision))
        for name in "BC":
            self.assertEqual(history.query(name, 6 * day, 1).on_since, 5 * day)
            self.assertIsNone(history.query(name, 6 * day, 2).on_since)
        self.assertTrue(history.work()["D"]["skipped"])
        self.assertEqual(history.work()["D"]["evaluated"], [])
        self.assertEqual(history.trace("D", 1), history.trace("D", 2))

    def test_microsecond_boundary(self):
        for stop in (14, 15, 16):
            with self.subTest(stop=stop):
                history = History("A", delay_us=5)
                records = [write("start", 10, True), write("stop", stop, False)]
                history.commit("one", 0, 20, records)
                self.assertEqual(history.query("B", 13).deadline, 15)
                self.assertIsNone(history.query("B", stop).deadline)
                for name in "BC":
                    self.assertEqual(
                        history.intervals(name), [(15, 16)] if stop == 16 else []
                    )
                    self.assertIsNone(history.query(name, stop).on_since)

    def test_rejected_correction_preserves_both_snapshots(self):
        history = History("A", delay_us=3)
        start = write("start", 2, True)
        history.commit("one", 0, 12, [start])
        moved = {**start, "operation_id": "move", "previous": "start", "at": 6}
        history.commit("two", 1, 12, [moved])
        stale = {**moved, "operation_id": "retry", "at": 7}
        with self.assertRaises(ValueError):
            history.commit("three", 2, 12, [stale])
        self.assertEqual(history.head, 2)
        self.assertEqual(history.query("C", 8, revision=1).on_since, 5)
        self.assertIsNone(history.query("C", 8).on_since)
        with self.assertRaises(ValueError):
            history.query("A", 13)
