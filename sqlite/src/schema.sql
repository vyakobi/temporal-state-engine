CREATE TABLE IF NOT EXISTS history (
    singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
    name      TEXT NOT NULL,
    model     TEXT NOT NULL,
    head      INTEGER NOT NULL DEFAULT 0,
    format    INTEGER NOT NULL
);

-- Номер спроби не повторюється навіть після вилучення незавершеної ревізії.
CREATE TABLE IF NOT EXISTS manifests (
    attempt    INTEGER PRIMARY KEY AUTOINCREMENT,
    revision   INTEGER NOT NULL UNIQUE,
    parent     INTEGER NOT NULL,
    horizon    INTEGER NOT NULL,
    semantics  INTEGER NOT NULL,
    batch      TEXT NOT NULL UNIQUE,
    payload    TEXT NOT NULL,
    complete   INTEGER NOT NULL DEFAULT 0 CHECK (complete IN (0, 1)),
    CHECK (revision = parent + 1)
);

CREATE TABLE IF NOT EXISTS receipts (
    batch    TEXT PRIMARY KEY,
    revision INTEGER NOT NULL UNIQUE REFERENCES manifests(revision)
);

CREATE TABLE IF NOT EXISTS events (
    attempt   INTEGER NOT NULL REFERENCES manifests ON DELETE CASCADE,
    operation TEXT PRIMARY KEY,
    event     TEXT NOT NULL,
    entity    TEXT,
    source    TEXT,
    starts    INTEGER,
    ends      INTEGER,
    record    TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS event_versions ON events(event, attempt);
CREATE INDEX IF NOT EXISTS entity_time ON events(entity, starts);
CREATE INDEX IF NOT EXISTS edge_out ON events(source, starts, ends, entity);
CREATE INDEX IF NOT EXISTS edge_in ON events(entity, starts, ends, source);

-- Хронологія зберігає пояснення й повні стани в контрольних точках.
CREATE TABLE IF NOT EXISTS results (
    attempt   INTEGER NOT NULL REFERENCES manifests ON DELETE CASCADE,
    entity    TEXT NOT NULL,
    intervals TEXT NOT NULL,
    trace     TEXT NOT NULL,
    PRIMARY KEY (attempt, entity)
);

-- Для незміненої сутності посилаємося безпосередньо на попередній результат.
CREATE TABLE IF NOT EXISTS tracks (
    attempt INTEGER NOT NULL REFERENCES manifests ON DELETE CASCADE,
    entity  TEXT NOT NULL,
    origin  INTEGER NOT NULL,
    PRIMARY KEY (attempt, entity),
    FOREIGN KEY (origin, entity) REFERENCES results(attempt, entity)
);
