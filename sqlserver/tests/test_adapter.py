import json
import os
import unittest
from unittest.mock import MagicMock

import pymssql
from temporal_state_engine import History
from tse_sqlserver import (
    create_results,
    deliver,
    read_changes,
    read_snapshot,
    snapshot_changes,
)


class ChangeTests(unittest.TestCase):
    def test_reject_duplicate_names_at_every_depth_before_import(self):
        connection = MagicMock()
        cursor = connection.cursor.return_value.__enter__.return_value

        def read(payload):
            cursor.__iter__.return_value = [
                {
                    "operation_id": "first",
                    "event_id": "start",
                    "previous": None,
                    "change_json": payload,
                }
            ]
            return read_changes(connection, "SELECT * FROM #changes")

        prefix = '{"kind":"fact","entity":"A","at":1,"sequence":0,'
        for payload in [
            prefix + '"value":true,"value":false}',
            prefix + '"value":false,"value":true}',
            (
                '{"kind":"rules","entity":"B","at":2,"sequence":0,"rules":['
                '{"from":"off","to":"on","priority":0,"when":{"active":"A","active":"D"}}]}'
            ),
        ]:
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                read(payload)
        valid = read(prefix + '"value":true}')
        history = History("A", 5)
        history.apply({"id": "one", "parent": 0, "horizon": 12, "changes": valid})
        self.assertEqual(history.intervals("C"), [(6, None)])


class SnapshotTests(unittest.TestCase):
    def test_stable_keys_and_complete_snapshots(self):
        first = {"A": True, "D": False}
        changed = {"D": False, "A": False}
        before = snapshot_changes("A", 1, first)
        after = snapshot_changes("A", 10, changed, first)
        self.assertEqual(len(after), 1)
        self.assertEqual(after, snapshot_changes("A", 10, changed, first))
        self.assertNotEqual(before[0]["event_id"], after[0]["event_id"])
        self.assertEqual(snapshot_changes("A", 11, first, first), [])
        with self.assertRaises(ValueError):
            snapshot_changes("A", 10, {"D": True}, first)
        with self.assertRaises(ValueError):
            snapshot_changes("A", 10, {"D": False, "A": 1}, first)
        history = History("A", 5)
        history.apply(
            {"id": "one", "parent": 0, "horizon": 12, "changes": before + after}
        )
        self.assertEqual(history.intervals("C"), [(6, 10)])


@unittest.skipUnless(
    os.getenv("TSE_SQLSERVER_TEST_PASSWORD"), "Потрібен окремий тестовий SQL Server"
)
class IntegrationTests(unittest.TestCase):
    def setUp(self):
        self.db = pymssql.connect(
            server="127.0.0.1",
            port="14333",
            user="sa",
            password=os.environ["TSE_SQLSERVER_TEST_PASSWORD"],
            database="tempdb",
            autocommit=False,
            login_timeout=10,
            timeout=30,
        )
        self.addCleanup(self.db.close)

    def test_reject_duplicate_names_from_sql_server(self):
        with self.assertRaises(ValueError):
            read_changes(
                self.db,
                """
                SELECT 'first' AS operation_id, 'start' AS event_id,
                       NULL AS previous, %s AS change_json
                """,
                (
                    '{"kind":"fact","entity":"A","at":1,"sequence":0,"value":true,"value":false}',
                ),
            )

    def test_import_changes_and_dated_snapshots(self):
        with self.db.cursor() as cursor:
            cursor.execute("""
                CREATE TABLE #facts (
                    observed_at BIGINT, entity VARCHAR(8), value BIT
                )
                INSERT INTO #facts VALUES (1, 'A', 1), (10, 'A', 0)
            """)
        query = "SELECT entity, value FROM #facts WHERE observed_at = %s"
        first = read_snapshot(self.db, query, (1,))
        last = read_snapshot(self.db, query, (10,))
        start = snapshot_changes("A", 1, first)
        stop = snapshot_changes("A", 10, last, first)
        history = History("A", 5)
        history.apply(
            {"id": "one", "parent": 0, "horizon": 12, "changes": start + stop}
        )
        self.assertEqual(history.intervals("C"), [(6, 10)])
        change = {**start[0]["change"], "at": 3}
        changes = read_changes(
            self.db,
            """
            SELECT 'move' AS operation_id, %s AS event_id,
                   %s AS previous, %s AS change_json
            """,
            (start[0]["event_id"], start[0]["operation_id"], json.dumps(change)),
        )
        batch = {"id": "two", "parent": 1, "horizon": 12, "changes": changes}
        self.assertEqual(history.apply(batch), 2)
        self.assertEqual(history.apply(batch), 2)
        self.assertEqual(history.intervals("C"), [(8, 10)])
        self.assertTrue(history.verify_full())

    def test_delivery_rolls_back_and_retries_by_revision(self):
        history = History("A", 5)
        for parent, at in enumerate((1, 10)):
            history.apply(
                {
                    "id": str(parent),
                    "parent": parent,
                    "horizon": 12,
                    "changes": snapshot_changes("A", at, {"A": not parent}),
                }
            )
        create_results(self.db, "#results")
        self.db.commit()
        self.assertEqual(deliver(self.db, "#results", history, 1, "ABCD"), 4)
        self.assertEqual(deliver(self.db, "#results", history, 1, "DCBA"), 0)
        # Перший рядок уже записано, коли читання невідомої сутності дає помилку.
        with self.assertRaises(ValueError):
            deliver(self.db, "#results", history, 2, ["A", "Z"])
        self.assertEqual(deliver(self.db, "#results", history, 2, "ABCD"), 4)
        with self.db.cursor() as cursor:
            cursor.execute("SELECT revision, payload FROM #results ORDER BY revision")
            rows = cursor.fetchall()
            self.assertEqual(len(rows), 8)
            self.assertIn(
                [[6, 10]], [json.loads(p)["intervals"] for r, p in rows if r == 2]
            )
            cursor.execute("UPDATE #results SET payload = N'{}' WHERE revision = 1")
        self.db.commit()
        with self.assertRaises(ValueError):
            deliver(self.db, "#results", history, 1, "ABCD")
        self.assertEqual(history.head, 2)
