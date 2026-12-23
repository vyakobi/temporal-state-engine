//! Локальне зберігання однієї історії у файлі SQLite.
//! Записувач публікує ревізії послідовно. Читачі можуть незалежно
//! відкрити опубліковану ревізію й надалі бачити саме її результати.
//!
//! ```
//! use temporal_state_engine::{Model, Update};
//! use temporal_state_engine_sqlite::{Snapshot, Store};
//!
//! # fn main() -> Result<(), String> {
//! let directory = tempfile::tempdir().map_err(|e| e.to_string())?;
//! let path = directory.path().join("history.db");
//! let mut writer = Store::open(&path, "A".into(), Model::delayed(5)?)?;
//! let batch = Update::from_json(r#"{
//!     "id": "one", "parent": 0, "horizon": 12,
//!     "changes": [{
//!         "operation_id": "first", "event_id": "start",
//!         "change": {"kind": "fact", "entity": "A", "at": 1, "sequence": 0, "value": true}
//!     }]
//! }"#)?;
//! let revision = writer.apply(batch.clone())?;
//! let reader = Snapshot::open(&path, Some(revision))?;
//! assert_eq!(reader.intervals("C")?, [(6, None)]);
//! drop(writer);
//! let mut reopened = Store::open(&path, "A".into(), Model::delayed(5)?)?;
//! assert_eq!(reopened.apply(batch)?, revision);
//! # Ok(())
//! # }
//! ```

mod publication;
mod snapshot;
#[cfg(test)]
mod tests;

use rusqlite::{Connection, TransactionBehavior, params};
pub use snapshot::Snapshot;
use std::path::Path;
use std::sync::Mutex;
use temporal_state_engine::{History, Model, Update};

const FORMAT: i64 = 1;
const SEMANTICS: i64 = 1;

/// Результат операції або пояснення помилки.
pub type Result<T> = std::result::Result<T, String>;

fn sql(error: rusqlite::Error) -> String {
    match error.sqlite_error() {
        Some(detail) => format!("Помилка SQLite, код {}", detail.extended_code),
        None => "Немає запису або його формат не відповідає схемі SQLite".into(),
    }
}

fn ensure(ok: bool) -> Result<()> {
    if ok {
        Ok(())
    } else {
        Err("Історія змінилася або порушено цілісність ревізії".into())
    }
}

fn head(connection: &Connection) -> Result<usize> {
    connection
        .query_row("SELECT head FROM history WHERE singleton = 1", [], |row| {
            row.get(0)
        })
        .map_err(sql)
}

fn recover(connection: &mut Connection, id: String, model: Model) -> Result<History> {
    let mut history = History::with_model(id, model.clone())?;
    let tx = connection
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(sql)?;
    tx.execute_batch(include_str!("schema.sql")).map_err(sql)?;
    let schema = model.to_json();
    tx.execute(
        "INSERT INTO history (singleton, name, model, format)
         VALUES (1, ?1, ?2, ?3)
         ON CONFLICT(singleton) DO NOTHING",
        params![history.id(), schema, FORMAT],
    )
    .map_err(sql)?;
    let matches: bool = tx
        .query_row(
            "SELECT name = ?1 AND model = ?2 AND format = ?3
             FROM history WHERE singleton = 1",
            params![history.id(), schema, FORMAT],
            |row| row.get(0),
        )
        .map_err(sql)?;
    if !matches {
        return Err("Ідентифікатор історії, модель або формат сховища не збігаються".into());
    }
    tx.execute("DELETE FROM manifests WHERE complete = 0", [])
        .map_err(sql)?;
    let published = head(&tx)?;
    tx.commit().map_err(sql)?;

    // Після фіксації номера читаємо лише незмінні опубліковані пакети.
    // Відбудовуємо внутрішні індекси й контрольні точки з журналу.
    // Збережене пояснення не використовується як стан нової версії рушія.
    let mut query = connection
        .prepare(
            "SELECT m.revision, m.parent, m.horizon, m.batch, m.payload, m.semantics
             FROM manifests AS m
             JOIN receipts AS r ON r.revision = m.revision AND r.batch = m.batch
             WHERE m.complete = 1 AND m.revision <= ?1
             ORDER BY m.revision",
        )
        .map_err(sql)?;
    let mut rows = query.query([published]).map_err(sql)?;
    while let Some(row) = rows.next().map_err(sql)? {
        let revision: usize = row.get(0).map_err(sql)?;
        ensure(row.get::<_, usize>(1).map_err(sql)? == history.head())?;
        ensure(row.get::<_, i64>(5).map_err(sql)? == SEMANTICS)?;
        let batch = Update::from_json(&row.get::<_, String>(4).map_err(sql)?)?;
        ensure(batch.horizon() == row.get::<_, i64>(2).map_err(sql)?)?;
        ensure(batch.id() == row.get::<_, String>(3).map_err(sql)?)?;
        ensure(history.apply(batch)? == revision)?;
    }
    ensure(history.head() == published)?;
    Ok(history)
}

/// Записувач із локальною копією опублікованих ревізій.
/// Для одного файлу використовуйте один записувач і довільну кількість читачів.
pub struct Store {
    connection: Mutex<Connection>,
    history: History,
}

impl Store {
    /// Створює файл або відновлює історію за її ідентифікатором і початковою моделлю.
    pub fn open(path: impl AsRef<Path>, id: String, model: Model) -> Result<Self> {
        let mut connection = Connection::open(path).map_err(sql)?;
        connection
            .execute_batch(
                "PRAGMA foreign_keys = ON;
                 PRAGMA journal_mode = WAL;
                 PRAGMA synchronous = FULL;",
            )
            .map_err(sql)?;
        let history = recover(&mut connection, id, model)?;
        Ok(Self {
            connection: Mutex::new(connection),
            history,
        })
    }

    /// Повертає історію станом на останнє відкриття або успішний запис.
    pub fn history(&self) -> &History {
        &self.history
    }

    /// Задає кількість потоків для обчислення наступних ревізій.
    pub fn set_workers(&mut self, workers: usize) -> Result<()> {
        self.history.set_workers(workers).map_err(String::from)
    }

    /// Публікує весь пакет або повертає номер раніше опублікованої ревізії.
    /// Після втрати підтвердження відкрийте файл знову й повторіть той самий пакет.
    pub fn apply(&mut self, update: Update) -> Result<usize> {
        // Незмінні ревізії та журнал спільні до початку обчислення.
        // Замінюємо локальну копію лише після фіксації обох транзакцій.
        let mut candidate = self.history.clone();
        let revision = candidate.apply(update)?;
        if revision <= self.history.head() {
            return Ok(revision);
        }
        let connection = self
            .connection
            .get_mut()
            .map_err(|_| "З’єднання недоступне")?;
        let attempt = publication::stage(connection, &candidate)?;
        publication::publish(connection, attempt)?;
        self.history = candidate;
        Ok(revision)
    }
}
