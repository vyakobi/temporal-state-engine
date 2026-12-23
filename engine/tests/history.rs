use temporal_state_engine::{Batch, Change, Entity::*, History};

fn input(id: &str, at: i64, on: bool) -> Change {
    Change {
        event_id: id.into(),
        operation_id: id.into(),
        previous: None,
        entity: A,
        at,
        sequence: 0,
        on,
    }
}

fn batch(id: &str, parent: usize, changes: Vec<Change>) -> Batch {
    Batch {
        id: id.into(),
        parent,
        horizon: 20,
        changes,
    }
}

#[test]
fn retry_recovers_receipt_without_restoring_old_data() {
    let mut h = History::new("A".into(), 5).unwrap();
    let mut first = batch(
        "one",
        0,
        vec![input("start", 1, true), input("stop", 10, false)],
    );
    assert_eq!(h.commit(first.clone()), Ok(1));
    let moved = Change {
        event_id: "start".into(),
        previous: Some("start".into()),
        ..input("move", 3, true)
    };
    assert_eq!(h.commit(batch("two", 1, vec![moved])), Ok(2));
    first.changes.reverse();
    assert_eq!(h.commit(first.clone()), Ok(1));
    first.horizon += 1;
    assert!(h.commit(first).is_err());
    assert_eq!(h.head(), 2);
    assert_eq!(h.intervals(B, Some(1)).unwrap(), [(6, Some(10))]);
    assert_eq!(h.intervals(C, None).unwrap(), [(8, Some(10))]);
    // Повторне виконання операції не відновлює вже замінену версію події.
    h.commit(batch("three", 2, vec![input("start", 1, true)]))
        .unwrap();
    h.commit(batch("four", 3, vec![])).unwrap();
    assert_eq!(h.query(A, 4, None).unwrap().on_since, Some(3));
}

#[test]
fn failed_batches_leave_no_partial_changes_or_receipts() {
    let mut h = History::new("A".into(), 5).unwrap();
    h.commit(batch("one", 0, vec![input("x", 1, true)]))
        .unwrap();
    assert!(h.commit(batch("two", 0, vec![])).is_err());
    for invalid in [
        input("x", 2, true),
        Change {
            entity: B,
            ..input("b", 1, false)
        },
        Change {
            event_id: "x".into(),
            previous: Some("stale".into()),
            ..input("z", 2, true)
        },
        input("conflict", 1, false),
    ] {
        assert!(
            h.commit(batch("two", 1, vec![input("end", 9, false), invalid]))
                .is_err()
        );
        assert_eq!(h.head(), 1);
        assert_eq!(h.query(B, 10, None).unwrap().on_since, Some(6));
    }
    assert_eq!(
        h.commit(batch("two", 1, vec![input("end", 8, false)])),
        Ok(2)
    );
    assert_eq!(h.intervals(C, None).unwrap(), [(6, Some(8))]);
}

#[test]
fn only_the_final_write_at_the_deadline_is_visible() {
    for reverse in [true, false] {
        let mut h = History::new("A".into(), 5).unwrap();
        let mut records = vec![
            input("start", 0, true),
            input("stop", 5, false),
            Change {
                sequence: 1,
                ..input("keep", 5, true)
            },
            Change {
                entity: D,
                ..input("d", 5, true)
            },
        ];
        if reverse {
            records.reverse();
        }
        h.commit(batch("one", 0, records)).unwrap();
        assert_eq!(h.intervals(A, None).unwrap(), [(0, None)]);
        for entity in [B, C, D] {
            assert_eq!(h.intervals(entity, None).unwrap(), [(5, None)]);
        }
    }
}

#[test]
fn cancelled_timer_cannot_fire_after_restart() {
    let mut h = History::new("A".into(), 5).unwrap();
    h.commit(batch(
        "one",
        0,
        vec![
            input("start", 1, true),
            input("cancel", 2, false),
            input("again", 3, true),
            input("repeat", 4, true),
        ],
    ))
    .unwrap();
    assert_eq!(h.query(B, 6, None).unwrap().deadline, Some(8));
    assert_eq!(h.intervals(B, None).unwrap(), [(8, None)]);
    assert_eq!(h.query(C, 8, None).unwrap().on_since, Some(8));
}

#[test]
fn horizon_is_inclusive_and_does_not_advance_on_read() {
    let mut h = History::new("A".into(), 5).unwrap();
    assert!(h.query(A, 1, None).is_err());
    h.commit(batch(
        "one",
        0,
        vec![input("x", 16, true), input("y", 22, false)],
    ))
    .unwrap();
    assert_eq!(h.query(B, 20, None).unwrap().deadline, Some(21));
    assert!(h.query(B, 21, None).is_err());
    h.commit(Batch {
        horizon: 21,
        ..batch("two", 1, vec![])
    })
    .unwrap();
    assert_eq!(h.intervals(B, None).unwrap(), [(21, None)]);
    assert!(h.query(B, 21, Some(1)).is_err());
    h.commit(Batch {
        horizon: 22,
        ..batch("three", 2, vec![])
    })
    .unwrap();
    assert_eq!(h.intervals(C, None).unwrap(), [(21, Some(22))]);
}

#[test]
fn deadlines_must_be_representable_and_in_the_future() {
    assert!(History::new("A".into(), 0).is_err());
    let mut h = History::new("A".into(), 1).unwrap();
    let mut b = batch("one", 0, vec![input("x", i64::MAX, true)]);
    b.horizon = i64::MAX;
    assert!(h.commit(b).is_err());
    assert_eq!(h.head(), 0);
}
