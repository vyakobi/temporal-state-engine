use super::{Result, SEMANTICS, ensure, sql};
use rusqlite::{Connection, Transaction, TransactionBehavior, params};
use serde_json::Value;
use temporal_state_engine::History;

fn index_events(tx: &Transaction<'_>, attempt: i64, payload: &str) -> Result<()> {
    let batch: Value = serde_json::from_str(payload).map_err(|_| "Пошкоджений пакет змін")?;
    let mut insert = tx
        .prepare(
            "INSERT INTO events (attempt, operation, event, entity, source, starts, ends, record)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
             ON CONFLICT(operation) DO NOTHING",
        )
        .map_err(sql)?;
    // Рушій уже перевірив тотожність повторно поданих операцій.
    // Зберігаємо їх у пакеті, а в індексі лишаємо першу реєстрацію.
    for op in batch["changes"].as_array().ok_or("Відсутні зміни пакета")? {
        let action = &op["change"];
        insert
            .execute(params![
                attempt,
                op["operation_id"].as_str(),
                op["event_id"].as_str(),
                action["entity"]
                    .as_str()
                    .or_else(|| action["target"].as_str()),
                action["source"].as_str(),
                action["at"].as_i64().or_else(|| action["from"].as_i64()),
                action["to"].as_i64(),
                op.to_string()
            ])
            .map_err(sql)?;
    }
    Ok(())
}

fn store_results(tx: &Transaction<'_>, attempt: i64, history: &History) -> Result<()> {
    for (name, work) in history.work(None)? {
        let origin = if work.skipped {
            tx.query_row(
                "SELECT t.origin
                 FROM tracks AS t
                 JOIN manifests AS m ON m.attempt = t.attempt
                 WHERE m.revision = ?1 AND m.complete = 1 AND t.entity = ?2",
                params![history.head() - 1, name],
                |row| row.get::<_, i64>(0),
            )
            .map_err(sql)?
        } else {
            let intervals = serde_json::to_string(&history.intervals_for(name, None)?)
                .map_err(|_| "Не вдалося записати інтервали")?;
            tx.execute(
                "INSERT INTO results (attempt, entity, intervals, trace)
                 VALUES (?1, ?2, ?3, ?4)",
                params![attempt, name, intervals, history.trace_json(name, None)?],
            )
            .map_err(sql)?;
            attempt
        };
        tx.execute(
            "INSERT INTO tracks (attempt, entity, origin) VALUES (?1, ?2, ?3)",
            params![attempt, name, origin],
        )
        .map_err(sql)?;
    }
    Ok(())
}

pub(super) fn stage(connection: &mut Connection, history: &History) -> Result<i64> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql)?;
    ensure(super::head(&tx)? == history.head() - 1)?;
    tx.execute("DELETE FROM manifests WHERE complete = 0", [])
        .map_err(sql)?;
    let batch = history.update(None)?;
    let payload = batch.to_json();
    tx.execute(
        "INSERT INTO manifests (revision, parent, horizon, semantics, batch, payload)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
        params![
            history.head(),
            history.head() - 1,
            batch.horizon(),
            SEMANTICS,
            batch.id(),
            payload
        ],
    )
    .map_err(sql)?;
    let attempt = tx.last_insert_rowid();
    index_events(&tx, attempt, &payload)?;
    store_results(&tx, attempt, history)?;
    tx.commit().map_err(sql)?;
    Ok(attempt)
}

pub(super) fn publish(connection: &mut Connection, attempt: i64) -> Result<()> {
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql)?;
    // Інший записувач міг випередити нас або прибрати незавершену спробу.
    // Перевіряємо й батьківську ревізію, і унікальний номер цієї спроби.
    let completed = tx
        .execute(
            "UPDATE manifests
             SET complete = 1
             WHERE attempt = ?1 AND complete = 0
               AND parent = (SELECT head FROM history WHERE singleton = 1)",
            [attempt],
        )
        .map_err(sql)?;
    ensure(completed == 1)?;
    tx.execute(
        "INSERT INTO receipts (batch, revision)
         SELECT batch, revision FROM manifests WHERE attempt = ?1",
        [attempt],
    )
    .map_err(sql)?;
    let advanced = tx
        .execute(
            "UPDATE history
             SET head = (SELECT revision FROM manifests WHERE attempt = ?1)
             WHERE singleton = 1
               AND head = (SELECT parent FROM manifests WHERE attempt = ?1)",
            [attempt],
        )
        .map_err(sql)?;
    ensure(advanced == 1)?;
    tx.commit().map_err(sql)
}
