mod arrow;

use engine::{Batch, Change, Entity, Time, Update};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyString};

fn validate_names(schema: &Bound<'_, PyDict>) -> PyResult<()> {
    // JSON перетворює числові ключі на рядки. Перевіряємо назви до
    // серіалізації, щоб різні ключі, наприклад 1 і "1", не збіглися.
    if let Some(machines) = schema.get_item("machines")?
        && let Ok(machines) = machines.cast::<PyDict>()
    {
        for (name, machine) in machines {
            if !name.is_instance_of::<PyString>() {
                return Err(PyValueError::new_err("Назва сутності має бути рядком"));
            }
            if let Ok(machine) = machine.cast::<PyDict>()
                && let Some(parameters) = machine.get_item("parameters")?
                && let Ok(parameters) = parameters.cast::<PyDict>()
                && parameters
                    .iter()
                    .any(|(key, _)| !key.is_instance_of::<PyString>())
            {
                return Err(PyValueError::new_err("Назва параметра має бути рядком"));
            }
        }
    }
    Ok(())
}

// Перетворюємо весь пакет на межі з Python. Під час обчислення
// переходів рушій працює лише з типізованими значеннями Rust.
fn encode(value: &Bound<'_, PyDict>) -> PyResult<String> {
    value
        .py()
        .import("json")?
        .call_method1("dumps", (value,))?
        .extract()
}

fn decode(py: Python<'_>, data: String) -> PyResult<Py<PyAny>> {
    Ok(py.import("json")?.call_method1("loads", (data,))?.unbind())
}

/// Незмінна модель. Конструктор перевіряє схему, типи виразів і залежності.
#[pyclass(frozen, module = "temporal_state_engine")]
struct Model(engine::Model);

#[pymethods]
impl Model {
    #[new]
    fn new(py: Python<'_>, schema: &Bound<'_, PyDict>) -> PyResult<Self> {
        validate_names(schema)?;
        let data = encode(schema)?;
        py.detach(|| engine::Model::from_json(&data))
            .map(Self)
            .map_err(PyValueError::new_err)
    }

    /// Створює модель A–D із затримкою в мікросекундах.
    #[staticmethod]
    fn delayed(delay_us: Time) -> PyResult<Self> {
        engine::Model::delayed(delay_us)
            .map(Self)
            .map_err(PyValueError::new_err)
    }

    /// Повертає окрему копію опису моделі як словник.
    fn as_dict(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        decode(py, py.detach(|| self.0.to_json()))
    }

    /// Порядок обчислення сутностей з урахуванням усіх дозволених залежностей.
    #[getter]
    fn order(&self) -> Vec<String> {
        self.0.order().to_vec()
    }
}

fn entity(name: &str) -> PyResult<Entity> {
    match name {
        "A" => Ok(Entity::A),
        "B" => Ok(Entity::B),
        "C" => Ok(Entity::C),
        "D" => Ok(Entity::D),
        _ => Err(PyValueError::new_err(
            "Укажіть одну із сутностей A, B, C або D",
        )),
    }
}

#[derive(FromPyObject)]
#[pyo3(from_item_all)]
struct Record {
    operation_id: String,
    event_id: String,
    previous: Option<String>,
    entity: String,
    at: Time,
    sequence: u64,
    on: bool,
}

impl TryFrom<Record> for Change {
    type Error = PyErr;

    fn try_from(record: Record) -> PyResult<Self> {
        Ok(Self {
            operation_id: record.operation_id,
            event_id: record.event_id,
            previous: record.previous,
            entity: entity(&record.entity)?,
            at: record.at,
            sequence: record.sequence,
            on: record.on,
        })
    }
}

/// Стан сутності в задану мить. Час вимірюється в мікросекундах від початку епохи Unix (UTC).
/// on_since — початок інтервалу активності або None, якщо сутність неактивна.
/// deadline — час спрацювання таймера або None, якщо таймера немає.
#[pyclass(frozen, get_all, module = "temporal_state_engine")]
struct Observation {
    on_since: Option<Time>,
    deadline: Option<Time>,
}

enum Backend {
    Memory(engine::History),
    Sqlite(storage::Store),
}

// Обидва сховища надають однакове представлення для читання.
// Запис завжди проходить через координатор обраного сховища.
impl std::ops::Deref for Backend {
    type Target = engine::History;

    fn deref(&self) -> &Self::Target {
        match self {
            Self::Memory(history) => history,
            Self::Sqlite(store) => store.history(),
        }
    }
}

impl Backend {
    fn apply(&mut self, update: Update) -> Result<usize, String> {
        match self {
            Self::Memory(history) => history.apply(update).map_err(String::from),
            Self::Sqlite(store) => store.apply(update),
        }
    }
}

/// Історія станів. Конструктор із затримкою delay_us створює вбудовану модель.
/// Події незалежно задають стани A та D. Якщо A залишається активною протягом
/// заданого часу, B стає активною. Щойно A стає неактивною, B також неактивна.
/// C активна тоді й лише тоді, коли активна B.
/// Поки B очікує на спрацювання таймера, C залишається неактивною.
#[pyclass(module = "temporal_state_engine")]
struct History(Backend);

#[pymethods]
impl History {
    #[new]
    fn new(id: String, delay_us: i64) -> PyResult<Self> {
        engine::History::new(id, delay_us)
            .map(|history| Self(Backend::Memory(history)))
            .map_err(PyValueError::new_err)
    }

    /// Створює порожню історію за перевіреною моделлю.
    #[staticmethod]
    fn from_model(py: Python<'_>, id: String, model: &Model) -> PyResult<Self> {
        py.detach(|| engine::History::with_model(id, model.0.clone()))
            .map(|history| Self(Backend::Memory(history)))
            .map_err(PyValueError::new_err)
    }

    /// Створює або відновлює історію у файлі SQLite. Для повторного
    /// відкриття вкажіть той самий ідентифікатор і початкову модель.
    #[staticmethod]
    fn open_sqlite(
        py: Python<'_>,
        path: std::path::PathBuf,
        id: String,
        model: &Model,
    ) -> PyResult<Self> {
        py.detach(|| storage::Store::open(path, id, model.0.clone()))
            .map(|store| Self(Backend::Sqlite(store)))
            .map_err(PyValueError::new_err)
    }

    /// Задає кількість робочих потоків. Спочатку рушій виконує обчислення послідовно.
    fn set_workers(&mut self, py: Python<'_>, workers: usize) -> PyResult<()> {
        py.detach(|| match &mut self.0 {
            Backend::Memory(history) => history.set_workers(workers).map_err(String::from),
            Backend::Sqlite(store) => store.set_workers(workers),
        })
        .map_err(PyValueError::new_err)
    }

    /// Повертає тривалості етапів у наносекундах. Час побудови вхідних
    /// даних підсумовано за всіма потоками й ураховано в обробці рівнів.
    #[pyo3(signature = (revision=None))]
    fn timing(&self, py: Python<'_>, revision: Option<usize>) -> PyResult<Py<PyAny>> {
        let timing = self.0.timing(revision).map_err(PyValueError::new_err)?;
        let data = serde_json::to_string(timing)
            .map_err(|_| PyValueError::new_err("Не вдалося записати тривалості етапів"))?;
        decode(py, data)
    }

    /// Об’єднує пакети pyarrow.RecordBatch в одну ревізію.
    /// Якщо хоча б один запис хибний, відхиляє всі зміни.
    fn apply_arrow(
        &mut self,
        py: Python<'_>,
        id: String,
        parent: usize,
        horizon: Time,
        chunks: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let batches = arrow::import(chunks)?;
        py.detach(|| {
            let update = arrow::update(id, parent, horizon, batches)?;
            self.0.apply(update)
        })
        .map_err(PyValueError::new_err)
    }

    /// Записує словник із полями id, parent, horizon і changes.
    /// Повертає номер ревізії. Помилка в будь-якій зміні відхиляє весь пакет.
    fn apply(&mut self, py: Python<'_>, batch: &Bound<'_, PyDict>) -> PyResult<usize> {
        let data = encode(batch)?;
        py.detach(|| {
            let update = Update::from_json(&data)?;
            self.0.apply(update)
        })
        .map_err(PyValueError::new_err)
    }

    #[getter]
    /// Сталий ідентифікатор історії для збереження результатів.
    fn id(&self) -> &str {
        self.0.id()
    }

    #[getter]
    /// Номер останньої опублікованої ревізії або нуль для порожньої історії.
    fn head(&self) -> usize {
        self.0.head()
    }

    /// Записує пакет змін і повертає номер ревізії. Для першого пакета вкажіть parent=0.
    /// Кожну зміну подайте словником із полями operation_id, event_id, previous
    /// (ідентифікатор попередньої операції або None), entity, at (час у мікросекундах),
    /// sequence та on. Обчислення охоплює всі зміни до миті horizon включно.
    fn commit(
        &mut self,
        py: Python<'_>,
        batch_id: String,
        parent: usize,
        horizon: Time,
        changes: Vec<Record>,
    ) -> PyResult<usize> {
        let batch = Batch {
            id: batch_id,
            parent,
            horizon,
            changes: changes
                .into_iter()
                .map(Change::try_from)
                .collect::<PyResult<_>>()?,
        };
        py.detach(|| self.0.apply(batch.into()))
            .map_err(PyValueError::new_err)
    }

    /// Повертає стан після всіх змін у задану мить у межах обчисленого періоду.
    /// Якщо номер ревізії не вказано, читає останню опубліковану ревізію.
    #[pyo3(signature = (name, at, revision=None))]
    fn query(&self, name: &str, at: Time, revision: Option<usize>) -> PyResult<Observation> {
        let state = self
            .0
            .observe(name, at, revision)
            .map_err(PyValueError::new_err)?;
        Ok(Observation {
            on_since: state.on_since,
            deadline: state.deadline,
        })
    }

    /// Повертає інтервали активності. Початок належить інтервалу, кінець — ні.
    /// Кінцева межа None означає, що сутність досі активна на момент завершення обчислень.
    /// Якщо номер ревізії не вказано, читає останню опубліковану ревізію.
    #[pyo3(signature = (name, revision=None))]
    fn intervals(
        &self,
        py: Python<'_>,
        name: &str,
        revision: Option<usize>,
    ) -> PyResult<Vec<(Time, Option<Time>)>> {
        py.detach(|| self.0.intervals_for(name, revision))
            .map_err(PyValueError::new_err)
    }

    /// Повертає стан автомата, таймер, вхідні дані, зв’язки та версії на задану мить.
    #[pyo3(signature = (name, at, revision=None))]
    fn state(
        &self,
        py: Python<'_>,
        name: &str,
        at: Time,
        revision: Option<usize>,
    ) -> PyResult<Py<PyAny>> {
        let data = py
            .detach(|| self.0.state_json(name, at, revision))
            .map_err(PyValueError::new_err)?;
        decode(py, data)
    }

    /// Повертає хронологію станів із поясненнями переходів, зокрема й повторно використані записи.
    #[pyo3(signature = (name, revision=None))]
    fn trace(&self, py: Python<'_>, name: &str, revision: Option<usize>) -> PyResult<Py<PyAny>> {
        let data = py
            .detach(|| self.0.trace_json(name, revision))
            .map_err(PyValueError::new_err)?;
        decode(py, data)
    }

    /// Повертає інтервали розбіжностей повного стану в межах спільного обчисленого періоду.
    fn differences(
        &self,
        py: Python<'_>,
        name: &str,
        before: usize,
        after: usize,
    ) -> PyResult<Vec<(Time, Option<Time>)>> {
        py.detach(|| self.0.differences(name, before, after))
            .map_err(PyValueError::new_err)
    }

    /// Показує, які моменти обчислено для кожної сутності та скільки контрольних точок використано повторно.
    #[pyo3(signature = (revision=None))]
    fn work(&self, py: Python<'_>, revision: Option<usize>) -> PyResult<Py<PyAny>> {
        let data = py
            .detach(|| {
                serde_json::to_string(self.0.work(revision)?)
                    .map_err(|_| "Не вдалося записати відомості про обчислення")
            })
            .map_err(PyValueError::new_err)?;
        decode(py, data)
    }

    /// Звіряє результат із повним відтворенням без контрольних точок. Історія не змінюється.
    #[pyo3(signature = (revision=None))]
    fn verify_full(&self, py: Python<'_>, revision: Option<usize>) -> PyResult<bool> {
        py.detach(|| self.0.verify_full(revision))
            .map_err(PyValueError::new_err)
    }
}

/// Відтворення станів сутностей за подіями та їхніми виправленнями.
#[pymodule]
fn temporal_state_engine(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Model>()?;
    module.add_class::<History>()?;
    module.add_class::<Observation>()?;
    module.add("__version__", env!("CARGO_PKG_VERSION"))
}
