import unittest

from temporal_state_engine import History

try:
    import pyarrow as pa
except ImportError:
    pa = None


@unittest.skipIf(pa is None, "Для перевірки пакетів Arrow потрібен pyarrow")
class ArrowTests(unittest.TestCase):
    def setUp(self):
        self.events = pa.record_batch(
            {
                "operation_id": ["start", "stop", "last"],
                "event_id": ["start", "stop", "last"],
                "entity": ["A", "A", "A"],
                "kind": ["fact"] * 3,
                "at": [1, 6, 6],
                "sequence": pa.array([0, 0, 1], type=pa.uint64()),
                "value": [True, False, True],
            }
        )

    def test_chunk_boundaries_preserve_simultaneous_writes_and_receipts(self):
        for workers in (1, 2, 4):
            history = History("A", 5)
            history.set_workers(workers)
            for split in range(4):
                chunks = [self.events.slice(0, split), self.events.slice(split)]
                self.assertEqual(history.apply_arrow("first", 0, 10, iter(chunks)), 1)
                self.assertEqual(history.intervals("C"), [(6, None)])
                self.assertTrue(history.verify_full())
            self.assertEqual(history.head, 1)

    def test_duplicate_rule_fields_reject_entire_batch_before_retry(self):
        history = History("A", 5)

        def rules(condition):
            rule = '{"from":"off","to":"on","priority":0,"when":' + condition + "}"
            return pa.record_batch(
                {
                    "operation_id": ["replace"],
                    "event_id": ["replace"],
                    "kind": ["rules"],
                    "entity": ["B"],
                    "at": [1],
                    "sequence": pa.array([0], type=pa.uint64()),
                    "rules": [f"[{rule}]"],
                }
            )

        for condition in [
            '{"active":"A","active":"A"}',
            '{"active":"D","active":"A"}',
            '{"active":"A","active":"D"}',
        ]:
            with self.subTest(condition=condition), self.assertRaises(ValueError):
                history.apply_arrow("one", 0, 10, [self.events, rules(condition)])
            self.assertEqual(history.head, 0)

        chunks = [self.events, rules('{"active":"A"}')]
        self.assertEqual(history.apply_arrow("one", 0, 10, chunks), 1)
        self.assertEqual(history.intervals("C"), [(1, None)])
        self.assertTrue(history.verify_full())

    def test_malformed_final_chunk_leaves_no_partial_write(self):
        history = History("A", 5)
        for bad in [
            self.events.select(["operation_id"]),
            self.events.rename_columns(["kind"] * self.events.num_columns),
            self.events.set_column(4, "at", pa.array([1.0, 2.0, 3.0])),
            self.events.set_column(0, "operation_id", pa.array(["x", None, "z"])),
            self.events.set_column(6, "value", pa.array([False, False, True])),
        ]:
            with self.assertRaises(ValueError):
                history.apply_arrow("one", 0, 10, [self.events, bad])
            self.assertEqual(history.head, 0)
        self.assertEqual(history.apply_arrow("one", 0, 10, [self.events]), 1)
