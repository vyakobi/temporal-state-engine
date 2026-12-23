import sqlite3
import tempfile
import unittest
from pathlib import Path

from temporal_state_engine import History, Model
from test_model import batch, fact, link, operation, rules


class StorageTests(unittest.TestCase):
    def test_reopen_preserves_links_rules_and_retry_receipts(self):
        schema = Model.delayed(5).as_dict()
        schema["machines"]["B"].update(links=["A", "D"], parameters={"enabled": True})
        model = Model(schema)
        condition = {"and": [{"parameter": "enabled"}, "any_linked"]}
        first = batch(
            0,
            operation("a", fact("A", 1, True)),
            operation("d", fact("D", 2, True)),
            operation("edge", link("A", "B", 2, 8)),
            operation(
                "rules",
                {
                    "kind": "rules",
                    "rules": rules(condition),
                    "entity": "B",
                    "at": 0,
                    "sequence": 0,
                },
            ),
        )
        second = batch(
            1,
            operation("swap", link("D", "B", 3, 9), event="edge", previous="edge"),
            operation(
                "limit",
                {
                    "kind": "parameter",
                    "name": "enabled",
                    "value": False,
                    "entity": "B",
                    "at": 7,
                    "sequence": 0,
                },
            ),
        )
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.sqlite"
            memory = History.from_model("A", model)
            for update in (first, second):
                writer = History.open_sqlite(path, "A", model)
                writer.set_workers(2)
                self.assertEqual(writer.apply(update), memory.apply(update))
                del writer
            history = History.open_sqlite(path, "A", model)
            self.assertEqual(history.apply(first), 1)
            self.assertEqual(history.apply(second), 2)
            self.assertEqual(history.intervals("C", 1), [(2, 8)])
            self.assertEqual(history.intervals("C"), [(3, 7)])
            for rev in (1, 2):
                self.assertTrue(history.verify_full(rev))
                for name in model.order:
                    self.assertEqual(history.trace(name, rev), memory.trace(name, rev))
            self.assertEqual(history.commit("last", 2, 31, []), 3)
            del history
            self.assertEqual(History.open_sqlite(path, "A", model).head, 3)
            db = sqlite3.connect(path)
            try:
                self.assertEqual(
                    db.execute("PRAGMA integrity_check").fetchone(), ("ok",)
                )
                self.assertEqual(db.execute("PRAGMA foreign_key_check").fetchall(), [])
            finally:
                db.close()
