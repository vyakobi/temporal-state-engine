use super::{FORMAT, Result, SEMANTICS, sql};
use rusqlite::{Connection, OpenFlags, params};
use std::path::Path;
use temporal_state_engine::Time;

/// Незмінне представлення опублікованої ревізії для читання з окремого з’єднання.
pub struct Snapshot {
    connection: Connection,
    revision: usize,
    attempt: i64,
}

impl Snapshot {
    /// Фіксує вказану ревізію або поточну на момент відкриття файлу.
    pub fn open(path: impl AsRef<Path>, revision: Option<usize>) -> Result<Self> {
        let connection =
            Connection::open_with_flags(path, OpenFlags::SQLITE_OPEN_READ_ONLY).map_err(sql)?;
        let (revision, attempt) = connection
            .query_row(
                "SELECT m.revision, m.attempt
                 FROM history AS h
                 JOIN manifests AS m ON m.revision = COALESCE(?1, h.head)
                 JOIN receipts AS r ON r.batch = m.batch AND r.revision = m.revision
                 WHERE h.singleton = 1 AND m.complete = 1 AND m.revision <= h.head
                   AND h.format = ?2 AND m.semantics = ?3",
                params![revision, FORMAT, SEMANTICS],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .map_err(sql)?;
        Ok(Self {
            connection,
            revision,
            attempt,
        })
    }

    /// Номер обраної ревізії.
    pub fn revision(&self) -> usize {
        self.revision
    }

    fn read(&self, name: &str, column: usize) -> Result<String> {
        self.connection
            .query_row(
                "SELECT r.intervals, r.trace
                 FROM tracks AS t
                 JOIN results AS r ON r.attempt = t.origin AND r.entity = t.entity
                 WHERE t.attempt = ?1 AND t.entity = ?2",
                params![self.attempt, name],
                |row| row.get(column),
            )
            .map_err(sql)
    }

    /// Повертає інтервали активності сутності з відкритою правою межею.
    pub fn intervals(&self, name: &str) -> Result<Vec<(Time, Option<Time>)>> {
        serde_json::from_str(&self.read(name, 0)?).map_err(|_| "Пошкоджені інтервали".into())
    }

    /// Повертає збережені стани, пояснення переходів і відомості про таймери.
    pub fn trace_json(&self, name: &str) -> Result<String> {
        self.read(name, 1)
    }
}
