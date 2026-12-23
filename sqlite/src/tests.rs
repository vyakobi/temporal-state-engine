use super::*;
use std::process::Command;
use tempfile::tempdir;
use temporal_state_engine::{Batch, Change, Entity, Time};

fn open(path: &Path) -> Store {
    Store::open(path, "A".into(), Model::delayed(5).unwrap()).unwrap()
}

fn batch(parent: usize, at: Time) -> Update {
    Batch {
        id: format!("batch-{parent}"),
        parent,
        horizon: 20,
        changes: vec![Change {
            operation_id: parent.to_string(),
            event_id: "start".into(),
            previous: parent.checked_sub(1).map(|n| n.to_string()),
            entity: Entity::A,
            at,
            sequence: 0,
            on: true,
        }],
    }
    .into()
}

#[test]
fn process_exit_before_and_after_publication() {
    // Дочірній процес завершується без закриття з’єднання. Так відрізняємо
    // відновлення після збою від звичайного виходу з області видимості.
    if let Some(path) = std::env::var_os("TSE_TEST_RECOVERY_FILE") {
        let mut writer = open(Path::new(&path));
        let mut pending = writer.history.clone();
        pending.apply(batch(1, 3)).unwrap();
        let db = writer.connection.get_mut().unwrap();
        let attempt = publication::stage(db, &pending).unwrap();
        if std::env::var("TSE_TEST_PHASE").unwrap() == "published" {
            publication::publish(db, attempt).unwrap();
        }
        std::process::exit(73);
    }
    for (phase, expected) in [("staged", 1), ("published", 2)] {
        let dir = tempdir().unwrap();
        let path = dir.path().join("history.db");
        open(&path).apply(batch(0, 1)).unwrap();
        let status = Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "tests::process_exit_before_and_after_publication",
            ])
            .env("TSE_TEST_RECOVERY_FILE", &path)
            .env("TSE_TEST_PHASE", phase)
            .status()
            .unwrap();
        assert_eq!(status.code(), Some(73));
        assert_eq!(Snapshot::open(&path, None).unwrap().revision(), expected);
        assert_eq!(Snapshot::open(&path, Some(2)).is_ok(), expected == 2);
        let mut writer = open(&path);
        assert_eq!(writer.history().head(), expected);
        assert_eq!(writer.apply(batch(1, 3)).unwrap(), 2);
        assert_eq!(writer.apply(batch(0, 1)).unwrap(), 1);
        assert!(writer.apply(batch(1, 4)).is_err());
        assert_eq!(writer.history().head(), 2);
        assert!(writer.history().verify_full(None).unwrap());
        for (revision, start) in [(1, 6), (2, 8)] {
            let snapshot = Snapshot::open(&path, Some(revision)).unwrap();
            assert_eq!(snapshot.intervals("C").unwrap(), [(start, None)]);
            for name in ["A", "B", "C", "D"] {
                assert_eq!(
                    snapshot.trace_json(name).unwrap(),
                    writer.history().trace_json(name, Some(revision)).unwrap()
                );
            }
        }
    }
}

#[test]
fn pinned_reader_survives_concurrent_publication_and_stale_writer() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("history.db");
    let mut writer = open(&path);
    writer.apply(batch(0, 1)).unwrap();
    let mut stale = open(&path);
    let reader = Snapshot::open(&path, None).unwrap();
    let mut pending = writer.history.clone();
    pending.apply(batch(1, 3)).unwrap();
    let db = writer.connection.get_mut().unwrap();
    let attempt = publication::stage(db, &pending).unwrap();
    assert_eq!(Snapshot::open(&path, None).unwrap().revision(), 1);
    assert!(Snapshot::open(&path, Some(2)).is_err());
    std::thread::scope(|scope| {
        scope.spawn(move || publication::publish(db, attempt).unwrap());
        for _ in 0..32 {
            assert_eq!(reader.intervals("B").unwrap(), [(6, None)]);
        }
    });
    assert!(stale.apply(batch(1, 2)).is_err());
    assert_eq!(reader.intervals("B").unwrap(), [(6, None)]);
    assert_eq!(
        Snapshot::open(&path, None).unwrap().intervals("B").unwrap(),
        [(8, None)]
    );
}

#[test]
fn discarded_attempt_cannot_publish_a_replacement_with_the_same_parent() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("history.db");
    let mut writer = open(&path);
    let mut candidate = writer.history.clone();
    candidate.apply(batch(0, 1)).unwrap();
    let db = writer.connection.get_mut().unwrap();
    let discarded = publication::stage(db, &candidate).unwrap();
    let mut replacement = writer.history.clone();
    replacement.apply(batch(0, 3)).unwrap();
    let current = publication::stage(db, &replacement).unwrap();
    assert_ne!(discarded, current);
    assert!(publication::publish(db, discarded).is_err());
    assert!(Snapshot::open(&path, None).is_err());
    publication::publish(db, current).unwrap();
    assert_eq!(
        Snapshot::open(&path, None).unwrap().intervals("B").unwrap(),
        [(8, None)]
    );
}

#[test]
fn failed_head_update_rolls_back_receipt_and_manifest() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("history.db");
    let mut writer = open(&path);
    writer.apply(batch(0, 1)).unwrap();
    let db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TRIGGER reject_head BEFORE UPDATE OF head ON history
         BEGIN
             SELECT RAISE(ABORT, 'Збій під час публікації');
         END;",
    )
    .unwrap();
    assert!(writer.apply(batch(1, 3)).is_err());
    assert_eq!(writer.history().head(), 1);
    assert_eq!(head(&db).unwrap(), 1);
    for query in [
        "SELECT count(*) FROM receipts",
        "SELECT count(*) FROM manifests WHERE complete = 1",
    ] {
        assert_eq!(
            db.query_row(query, [], |row| row.get::<_, i64>(0)).unwrap(),
            1
        );
    }
    db.execute_batch("DROP TRIGGER reject_head").unwrap();
    assert_eq!(writer.apply(batch(1, 3)).unwrap(), 2);
    assert!(Store::open(&path, "D".into(), Model::delayed(5).unwrap()).is_err());
    assert!(Store::open(&path, "A".into(), Model::delayed(6).unwrap()).is_err());
    assert_eq!(open(&path).history().head(), 2);
}
