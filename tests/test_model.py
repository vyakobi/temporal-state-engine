import random
import unittest

from temporal_state_engine import History, Model


def operation(key, action, *, previous=None, event=None):
    return {
        "operation_id": key,
        "event_id": event or key,
        "previous": previous,
        "change": action,
    }


def batch(parent, *changes):
    return {"id": str(parent), "parent": parent, "horizon": 30, "changes": changes}


def fact(name, at, value, sequence=0):
    return {
        "kind": "fact",
        "entity": name,
        "at": at,
        "sequence": sequence,
        "value": value,
    }


def link(source, target, start, end):
    return {
        "kind": "link",
        "source": source,
        "target": target,
        "from": start,
        "to": end,
    }


def rules(condition):
    return [
        {"from": "off", "to": "on", "priority": 0, "when": condition},
        {"from": "on", "to": "off", "priority": 1, "when": {"not": condition}},
    ]


def numeric_model(condition, *, missing="error", rounding="half_even"):
    return Model(
        {
            "version": 1,
            "decimal": {"precision": 4, "scale": 1, "rounding": rounding},
            "missing": missing,
            "machines": {
                "A": {
                    "initial": "off",
                    "active": ["on"],
                    "states": ["off", "on"],
                    "input": "decimal",
                    "parameters": {"k": 20},
                    "rules": rules(condition),
                }
            },
        }
    )


class ModelTests(unittest.TestCase):
    def test_retargeted_link_leaves_no_membership_at_the_old_target(self):
        schema = Model.delayed(3).as_dict()
        for name in "BC":
            machine = schema["machines"][name]
            machine["sources"] = []
            machine["links"] = ["A", "D"]
            machine["rules"] = rules("any_linked")
        history = History.from_model("A", Model(schema))
        history.apply(
            batch(
                0,
                operation("a", fact("A", 0, True)),
                operation("d", fact("D", 0, True)),
                operation("edge", link("A", "B", 1, 9)),
            )
        )
        for previous, key, action in [
            ("edge", "move", link("D", "C", 3, 7)),
            ("move", "remove", {"kind": "retract"}),
            ("remove", "restore", link("A", "B", 4, 12)),
        ]:
            edit = operation(key, action, previous=previous, event="edge")
            history.apply(batch(history.head, edit))
        expected = [([(1, 9)], []), ([], [(3, 7)]), ([], []), ([(4, 12)], [])]
        for revision, (b, c) in enumerate(expected, 1):
            self.assertEqual(history.intervals("B", revision), b)
            self.assertEqual(history.intervals("C", revision), c)
            self.assertTrue(history.verify_full(revision))

    def test_equal_writes_keep_the_last_event_in_identifier_order(self):
        history = History.from_model("A", Model.delayed(3))
        # Порядок операцій протилежний порядку подій. Для однакових записів
        # зберігаємо походження останньої події за її ідентифікатором.
        history.apply(
            batch(
                0,
                operation("z", fact("A", 1, True), event="a"),
                operation("m", fact("D", 1, True)),
                operation("a", fact("A", 1, True), event="z"),
            )
        )
        history.apply(batch(1, operation("add", fact("A", 7, False))))
        self.assertEqual(history.state("A", 1)["input_version"]["event"], "z")
        conflict = operation("edit", fact("A", 1, False), previous="a", event="z")
        with self.assertRaises(ValueError):
            history.apply(batch(2, conflict))
        self.assertEqual(history.head, 2)
        conflict["change"]["sequence"] = 1
        history.apply(batch(2, conflict))
        self.assertEqual(history.intervals("A"), [])
        self.assertEqual(history.intervals("A", 2), [(1, 7)])
        self.assertTrue(history.verify_full())

    def test_generated_corrections_match_full_replay_at_every_revision(self):
        for seed in (7, 31, 101):
            rng = random.Random(seed)
            history = History.from_model("A", Model.delayed(3))
            versions = {}
            snapshots = []
            for revision in range(1, 25):
                edits = []
                for slot in rng.sample(range(8), 3):
                    event = f"event-{slot}"
                    key = f"{event}-{revision}"
                    action = fact(
                        rng.choice("AD"),
                        rng.randrange(25),
                        rng.choice([True, False]),
                        slot,
                    )
                    edits.append(
                        operation(
                            key, action, previous=versions.get(event), event=event
                        )
                    )
                    versions[event] = key
                update = batch(history.head, *edits)
                update["horizon"] += revision // 8
                self.assertEqual(history.apply(update), revision)
                self.assertEqual(history.apply(update), revision)
                snapshots.append([history.trace(name) for name in "ABCD"])
            for revision, expected in enumerate(snapshots, 1):
                with self.subTest(seed=seed, revision=revision):
                    self.assertTrue(history.verify_full(revision))
                    self.assertEqual(
                        [history.trace(n, revision) for n in "ABCD"], expected
                    )

    def test_parallel_failures_are_ordered_and_leave_no_receipt(self):
        schema = Model.delayed(5).as_dict()
        schema["machines"]["A"]["rules"][0]["timer"] = {"at": 1}
        schema["machines"]["D"]["rules"][0]["when"] = {
            "eq": [{"div": [{"literal": 1}, {"literal": 0}]}, {"literal": 1}]
        }
        invalid = batch(
            0, operation("d", fact("D", 1, True)), operation("a", fact("A", 1, True))
        )
        messages = []
        for workers in (1, 2, 4):
            history = History.from_model("A", Model(schema))
            history.set_workers(workers)
            with self.assertRaises(ValueError):
                history.set_workers(0)
            with self.assertRaises(ValueError) as error:
                history.apply(invalid)
            messages.append(str(error.exception))
            self.assertEqual(history.head, 0)
            self.assertEqual(
                history.apply(batch(0, operation("a", fact("A", 0, True)))), 1
            )
            self.assertTrue(history.verify_full())
        self.assertEqual(len(set(messages)), 1)

    def test_model_rejects_key_collisions_before_json_encoding(self):
        for reverse in (False, True):
            for field in ("machines", "parameters"):
                with self.subTest(field=field, reverse=reverse):
                    schema = Model.delayed(5).as_dict()
                    machines = schema["machines"]
                    if field == "machines":
                        target = machines
                        first, second = machines["A"], machines["B"]
                    else:
                        target = machines["A"]["parameters"]
                        first, second = True, 7
                    entries = [(1, first), ("1", second)]
                    target.update(reversed(entries) if reverse else entries)
                    with self.assertRaises(ValueError):
                        Model(schema)
                    target["2"] = target.pop(1)
                    result = Model(schema).as_dict()["machines"]
                    if field == "parameters":
                        result = result["A"]["parameters"]
                    self.assertEqual(result["2"], first)
                    self.assertEqual(result["1"], second)

    def test_retraction_rejects_unexpected_fields_before_publication(self):
        history = History("A", 5)
        history.apply(batch(0, operation("start", fact("A", 1, True))))
        remove = operation(
            "remove", {"kind": "retract"}, previous="start", event="start"
        )
        invalid = {**remove, "change": {"kind": "retract", "entity": "D"}}
        with self.assertRaises(ValueError):
            history.apply(batch(1, invalid))
        self.assertEqual(history.head, 1)
        self.assertEqual(history.intervals("B"), [(6, None)])
        self.assertEqual(history.apply(batch(1, remove)), 2)
        self.assertEqual(history.intervals("B"), [])
        self.assertTrue(history.verify_full())

    def test_versioned_parameters_and_rules_apply_before_the_transition(self):
        condition = {"lt": [{"parameter": "k"}, "input"]}
        history = History.from_model("A", numeric_model(condition))
        records = [
            operation("first", fact("A", 1, 15)),
            operation("last", fact("A", 9, 0)),
        ]
        history.apply(batch(0, *records))
        self.assertEqual(history.intervals("A"), [])
        parameter = {
            "kind": "parameter",
            "entity": "A",
            "name": "k",
            "at": 4,
            "sequence": 0,
            "value": 15,
        }
        change = {
            "kind": "rules",
            "entity": "A",
            "at": 4,
            "sequence": 0,
            "rules": rules({"le": [{"parameter": "k"}, "input"]}),
        }
        update = batch(1, operation("rules", change), operation("param", parameter))
        self.assertEqual(history.apply(update), 2)
        self.assertEqual(history.intervals("A"), [(4, 9)])
        at_four = history.state("A", 4)
        self.assertEqual(at_four["rule_version"]["revision"], 2)
        self.assertEqual(at_four["parameter_versions"]["k"]["operation"], "param")
        self.assertEqual(history.state("A", 4, 1)["parameters"]["k"], 20)
        self.assertEqual(
            history.trace("A")[1]["transition"]["condition"], change["rules"][0]["when"]
        )
        history.apply(
            batch(
                2,
                operation(
                    "delete", {"kind": "retract"}, previous="rules", event="rules"
                ),
            )
        )
        self.assertEqual(history.intervals("A"), [])
        self.assertEqual(
            history.apply({**update, "changes": update["changes"][::-1]}), 2
        )
        self.assertEqual(history.head, 3)
        self.assertTrue(all(history.verify_full(i) for i in (1, 2, 3)))

    def test_link_membership_moves_between_equal_sources_and_targets(self):
        schema = Model.delayed(5).as_dict()
        for name in "BC":
            schema["machines"][name].update(
                sources=[], links=["A", "D"], rules=rules("any_linked")
            )
        model = Model(schema)
        self.assertLess(model.order.index("D"), model.order.index("B"))
        history = History.from_model("A", model)
        history.apply(
            batch(
                0,
                operation("a", fact("A", 1, True)),
                operation("d", fact("D", 1, True)),
                operation("link", link("A", "B", 2, 8)),
            )
        )
        history.apply(
            batch(
                1,
                operation("swap", link("D", "B", 2, 8), previous="link", event="link"),
            )
        )
        self.assertEqual(history.intervals("B", 1), history.intervals("B", 2))
        self.assertEqual(history.differences("B", 1, 2), [(2, 8)])
        self.assertEqual(history.state("B", 2)["members"]["link"]["source"], "D")
        self.assertFalse(history.work()["B"]["skipped"])
        history.apply(
            batch(
                2,
                operation("move", link("A", "C", 4, 10), previous="swap", event="link"),
            )
        )
        self.assertEqual(history.intervals("B"), [])
        self.assertEqual(history.intervals("C"), [(4, 10)])
        self.assertEqual(history.intervals("B", 2), [(2, 8)])
        self.assertTrue(history.verify_full())
        history.apply(
            batch(
                3, operation("drop", {"kind": "retract"}, previous="move", event="link")
            )
        )
        self.assertEqual(history.intervals("C"), [])
        self.assertTrue(history.verify_full())

    def test_link_aggregates_use_distinct_sources(self):
        for condition in ("all_linked", {"eq": ["count_active", {"literal": 2}]}):
            with self.subTest(condition=condition):
                schema = Model.delayed(5).as_dict()
                schema["machines"]["B"].update(
                    sources=[], links=["A", "D"], rules=rules(condition)
                )
                h = History.from_model("A", Model(schema))
                h.apply(
                    batch(
                        0,
                        operation("a", fact("A", 1, True)),
                        operation("d", fact("D", 5, True)),
                        operation("x", link("A", "B", 2, None)),
                        operation("y", link("A", "B", 2, 7)),
                        operation("z", link("D", "B", 2, None)),
                    )
                )
                self.assertEqual(h.intervals("B"), [(5, None)])
                self.assertEqual(h.intervals("C"), [(5, None)])
                self.assertTrue(h.verify_full())

    def test_missing_values_and_exact_arithmetic(self):
        param = {
            "kind": "parameter",
            "entity": "A",
            "at": 1,
            "name": "k",
            "sequence": 0,
            "value": 20,
        }
        change = batch(0, operation("k", param))
        condition = {"lt": ["input", {"parameter": "k"}]}
        with self.assertRaises(ValueError):
            History.from_model("A", numeric_model(condition)).apply(change)
        for guard, policy, expected in [
            (condition, "false", []),
            ({"or": [{"is_missing": "input"}, condition]}, "error", [(1, None)]),
        ]:
            h = History.from_model("A", numeric_model(guard, missing=policy))
            h.apply(change)
            self.assertEqual(h.intervals("A"), expected)

        # За масштабу 1 результат 0,7 / 2,0 дорівнює 0,35 до округлення.
        quotient = {
            "div": [
                {"sub": [{"add": ["input", {"literal": 10}]}, {"literal": 10}]},
                {"parameter": "k"},
            ]
        }
        for rounding, expected in [("half_even", 4), ("toward_zero", 3)]:
            guard = {
                "eq": [{"mul": [quotient, {"literal": 10}]}, {"literal": expected}]
            }
            h = History.from_model("A", numeric_model(guard, rounding=rounding))
            h.apply(batch(0, operation("v", fact("A", 1, 7))))
            self.assertEqual(h.intervals("A"), [(1, None)])
            with self.assertRaises(ValueError):
                h.apply(batch(1, operation("zero", {**param, "value": 0, "at": 2})))
            with self.assertRaises(ValueError):
                h.apply(batch(1, operation("overflow", fact("A", 2, 9999))))
            self.assertEqual(h.head, 1)
            self.assertTrue(h.verify_full())

    def test_failure_does_not_consume_receipt_or_operation(self):
        h = History("A", 5)
        action = operation("x", fact("A", 1, True))
        for invalid in [
            fact("A", 1, False),
            fact("A", 2, 2),
            fact("A", 2, 1.5),
            link("A", "D", 1, 2),
            {"kind": "retract"},
            {
                "kind": "rules",
                "entity": "A",
                "sequence": 0,
                "at": 2,
                "rules": rules({"active": "D"}),
            },
        ]:
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                h.apply(batch(0, action, operation("y", invalid)))
            self.assertEqual(h.head, 0)
        h.apply(batch(0, action, operation("y", fact("A", 1, False, 1))))
        self.assertEqual(h.intervals("A"), [])
        self.assertTrue(h.verify_full())
