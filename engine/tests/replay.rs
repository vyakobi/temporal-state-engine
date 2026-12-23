use serde_json::{Value, json};
use temporal_state_engine::{Entity::*, History, Model, Update};

fn change(id: &str, event: &str, prior: Option<&str>, action: Value) -> Value {
    json!({
        "operation_id": id,
        "event_id": event,
        "previous": prior,
        "change": action
    })
}

fn fact(at: i64, on: bool) -> Value {
    json!({"kind": "fact", "entity": "A", "at": at, "sequence": 0, "value": on})
}

fn rules_for_b(at: i64) -> Value {
    let schema: Value = serde_json::from_str(&Model::delayed(5).unwrap().to_json()).unwrap();
    json!({
        "kind": "rules",
        "entity": "B",
        "at": at,
        "sequence": 0,
        "rules": schema["machines"]["B"]["rules"]
    })
}

fn insert(id: &str, action: Value) -> Value {
    change(id, id, None, action)
}

fn update(parent: usize, changes: Vec<Value>) -> Update {
    let batch = json!({
        "id": parent.to_string(),
        "parent": parent,
        "horizon": 40,
        "changes": changes
    });
    Update::from_json(&batch.to_string()).unwrap()
}

fn trace(h: &History, name: &str, revision: usize) -> Value {
    serde_json::from_str(&h.trace_json(name, Some(revision)).unwrap()).unwrap()
}

#[test]
fn staged_updates_leave_shared_readers_and_failed_batches_unchanged() {
    let mut writer = History::new("A".into(), 3).unwrap();
    let initial = update(0, vec![insert("source", fact(1, true))]);
    writer.apply(initial.clone()).unwrap();
    let mut reader = writer.clone();
    let snapshot = trace(&reader, "A", 1);

    // Упорядкування за ідентифікатором ставить помилку посеред пакета.
    // Перші 512 операцій мають залишитися доступними для повторної спроби.
    let mut changes: Vec<_> = (0..1024)
        .map(|i| insert(&format!("op-{i:04}"), fact(2 + i, false)))
        .collect();
    let mut invalid = changes.clone();
    invalid[512]["previous"] = json!("missing");
    assert_eq!(
        writer.apply(update(1, invalid)),
        Err("Чинна версія події не збігається з очікуваною")
    );
    assert_eq!(writer.head(), 1);
    assert_eq!(trace(&writer, "A", 1), snapshot);

    changes.push(change("move", "source", Some("source"), fact(0, true)));
    let next = update(1, changes);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            assert_eq!(reader.apply(initial), Ok(1));
            assert_eq!(reader.head(), 1);
            assert_eq!(trace(&reader, "A", 1), snapshot);
            assert!(reader.verify_full(None).unwrap());
        });
        assert_eq!(writer.apply(next.clone()), Ok(2));
        assert_eq!(writer.apply(next), Ok(2));
    });
    assert_eq!(trace(&writer, "A", 1), snapshot);
    assert_eq!(writer.intervals(A, None).unwrap(), [(0, Some(2))]);
    assert!(writer.verify_full(None).unwrap());
    let branch = change("move", "source", Some("source"), fact(4, true));
    assert_eq!(reader.apply(update(1, vec![branch])), Ok(2));
    assert_eq!(reader.intervals(A, None).unwrap(), [(4, None)]);
}

#[test]
fn moved_start_replays_dependencies_without_evaluating_d() {
    let mut h = History::new("A".into(), 5).unwrap();
    h.apply(update(
        0,
        vec![
            insert("start", fact(1, true)),
            insert("stop", fact(10, false)),
            insert(
                "d",
                json!({"kind": "fact", "entity": "D", "at": 4, "sequence": 0, "value": true}),
            ),
        ],
    ))
    .unwrap();
    h.apply(update(
        1,
        vec![change("move", "start", Some("start"), fact(3, true))],
    ))
    .unwrap();
    let work = h.work(None).unwrap();
    assert!(work["D"].skipped);
    assert!(work["D"].evaluated.is_empty());
    assert_eq!(work["A"].first_change, Some(1));
    assert_eq!(work["B"].evaluated, [3, 8, 10]);
    assert_eq!(h.query(B, 4, Some(1)).unwrap().deadline, Some(6));
    assert_eq!(h.query(B, 4, None).unwrap().deadline, Some(8));
    assert_eq!(h.intervals(C, Some(1)).unwrap(), [(6, Some(10))]);
    assert_eq!(h.intervals(C, None).unwrap(), [(8, Some(10))]);
    assert_eq!(trace(&h, "D", 1), trace(&h, "D", 2));
    assert!(h.differences("D", 1, 2).unwrap().is_empty());
    assert_eq!(h.differences("A", 1, 2).unwrap(), [(1, Some(10))]);
    assert!(h.verify_full(None).unwrap());
}

#[test]
fn reset_converges_only_after_the_last_changed_input() {
    let mut h = History::new("A".into(), 5).unwrap();
    let reset = |at| json!({"kind": "reset", "entity": "A", "at": at, "sequence": 0});
    h.apply(update(
        0,
        vec![
            insert("prefix", fact(0, false)),
            insert("a", fact(1, true)),
            insert("reset", reset(10)),
            insert("b", fact(12, true)),
            insert("clear", reset(20)),
            insert("tail", fact(25, true)),
            insert("end", fact(35, false)),
        ],
    ))
    .unwrap();
    h.apply(update(
        1,
        vec![
            change("move-a", "a", Some("a"), fact(3, true)),
            change("move-b", "b", Some("b"), fact(13, true)),
        ],
    ))
    .unwrap();
    let work = h.work(None).unwrap();
    assert_eq!(work["A"].restored, Some(0));
    assert_eq!(work["A"].evaluated, [3, 10, 13, 20]);
    assert_eq!(work["A"].reused_suffix, 2);
    assert_eq!(
        h.differences("A", 1, 2).unwrap(),
        [(1, Some(10)), (12, Some(20))]
    );
    for name in ["B", "C"] {
        assert!(work[name].reused_suffix > 0);
        assert!(work[name].evaluated.iter().all(|&time| time <= 20));
    }
    assert_eq!(
        h.intervals(C, None).unwrap(),
        [(8, Some(10)), (18, Some(20)), (30, Some(35))]
    );
    assert!(h.verify_full(None).unwrap());
}

#[test]
fn a_matching_visible_state_does_not_erase_a_different_pending_timer() {
    let mut h = History::new("A".into(), 5).unwrap();
    h.apply(update(
        0,
        vec![
            insert("start", fact(1, true)),
            insert("boundary", rules_for_b(4)),
            insert("end", fact(10, false)),
        ],
    ))
    .unwrap();
    h.apply(update(
        1,
        vec![change("later", "start", Some("start"), fact(3, true))],
    ))
    .unwrap();
    let times = &h.work(None).unwrap()["B"].evaluated;
    assert!(times.contains(&4));
    assert!(times.contains(&8));
    assert_eq!(h.intervals(B, None).unwrap(), [(8, Some(10))]);
    assert!(h.verify_full(None).unwrap());
}

#[test]
fn equal_deadlines_preserve_the_rule_version_that_armed_each_timer() {
    let mut history = History::new("A".into(), 5).unwrap();
    history
        .apply(update(
            0,
            vec![
                insert("initial", rules_for_b(0)),
                insert("start", fact(1, true)),
                insert("common", rules_for_b(4)),
                insert("stop", fact(10, false)),
            ],
        ))
        .unwrap();

    // У мить 4 чинні правила й час спрацювання однакові. Лише таймер
    // зберігає відомості про версію правил, за якою його встановлено.
    let replacement = change("new", "initial", Some("initial"), rules_for_b(0));
    history.apply(update(1, vec![replacement])).unwrap();
    for (revision, operation) in [(1, "initial"), (2, "new")] {
        assert_eq!(
            history.query(B, 4, Some(revision)).unwrap().deadline,
            Some(6)
        );
        let steps = trace(&history, "B", revision);
        let expiry = steps
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["at"] == 6)
            .unwrap();
        assert_eq!(expiry["expired"]["rules"]["operation"], operation);
    }
    assert_eq!(history.differences("B", 1, 2).unwrap(), [(0, Some(6))]);
    let work = &history.work(None).unwrap()["B"];
    assert_eq!(work.evaluated, [0, 1, 4, 6]);
    assert_eq!(work.reused_suffix, 1);
    assert!(history.verify_full(None).unwrap());
}

#[test]
fn retraction_and_retry_keep_older_revisions_intact() {
    let mut h = History::new("A".into(), 5).unwrap();
    h.apply(update(
        0,
        vec![insert("a", fact(1, true)), insert("b", fact(10, false))],
    ))
    .unwrap();
    let removed = update(
        1,
        vec![change("remove", "a", Some("a"), json!({"kind": "retract"}))],
    );
    h.apply(removed.clone()).unwrap();
    assert!(h.intervals(C, None).unwrap().is_empty());
    assert!(h.verify_full(None).unwrap());
    let stale = update(2, vec![change("old", "a", Some("a"), fact(2, true))]);
    assert!(h.apply(stale).is_err());
    h.apply(update(
        2,
        vec![change("restore", "a", Some("remove"), fact(2, true))],
    ))
    .unwrap();
    assert_eq!(h.apply(removed), Ok(2));
    assert_eq!(h.head(), 3);
    assert_eq!(h.intervals(C, Some(1)).unwrap(), [(6, Some(10))]);
    assert_eq!(h.intervals(C, None).unwrap(), [(7, Some(10))]);
    assert!(h.verify_full(None).unwrap());
}

#[test]
fn absolute_timer_shared_with_a_write_uses_priority_once() {
    let mut data: Value = serde_json::from_str(&Model::delayed(5).unwrap().to_json()).unwrap();
    let a = &mut data["machines"]["A"];
    a["rules"] = json!([
        {"from": "off", "to": "on", "priority": 2, "when": "input", "timer": {"at": 7}},
        {"from": "on", "to": "off", "priority": 0, "when": "due"},
        {"from": "on", "to": "on", "priority": 1, "when": "input"}
    ]);
    let model = Model::from_json(&data.to_string()).unwrap();
    let mut h = History::with_model("A".into(), model).unwrap();
    h.apply(update(
        0,
        vec![insert("a", fact(2, true)), insert("b", fact(7, true))],
    ))
    .unwrap();
    assert_eq!(h.intervals(A, None).unwrap(), [(2, Some(7))]);
    assert!(h.intervals(B, None).unwrap().is_empty());
    assert_eq!(trace(&h, "A", 1)[1]["transition"]["priority"], 0);
    assert!(
        h.apply(update(1, vec![insert("late", fact(9, true))]))
            .is_err()
    );
    assert_eq!(h.head(), 1);
}
