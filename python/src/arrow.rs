use arrow_array::{Array, BooleanArray, Int64Array, RecordBatch, StringArray, UInt64Array};
use arrow_pyarrow::FromPyArrow;
use engine::{Time, Update};
use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

mod rules;

pub(super) fn import(chunks: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let class = chunks.py().import("pyarrow")?.getattr("RecordBatch")?;
    chunks
        .try_iter()?
        .map(|item| {
            let batch = item?;
            if !batch.is_instance(&class)? {
                return Err(PyValueError::new_err("Очікується пакет записів Arrow"));
            }
            RecordBatch::from_pyarrow_bound(&batch)
                .map_err(|_| PyValueError::new_err("Не вдалося прочитати пакет Arrow"))
        })
        .collect()
}

// Перевіряємо типи один раз на стовпець, зокрема й у порожніх пакетах.
enum Column<'a> {
    Text(&'a StringArray),
    Signed(&'a Int64Array),
    Sequence(&'a UInt64Array),
    Flag(&'a BooleanArray),
}

impl<'a> Column<'a> {
    fn bind(name: &str, array: &'a dyn Array) -> Result<Self, String> {
        let data = array.as_any();
        let column = match name {
            "operation_id" | "event_id" | "previous" | "kind" | "entity" | "name" | "source"
            | "target" | "rules" => data.downcast_ref().map(Self::Text),
            "at" | "from" | "to" => data.downcast_ref().map(Self::Signed),
            "sequence" => data.downcast_ref().map(Self::Sequence),
            "value" => data
                .downcast_ref()
                .map(Self::Flag)
                .or_else(|| data.downcast_ref().map(Self::Signed)),
            _ => return Err(format!("Невідомий стовпець Arrow «{name}»")),
        };
        column.ok_or_else(|| format!("Хибний тип стовпця Arrow «{name}»"))
    }

    fn get(&self, row: usize) -> Option<Value> {
        match self {
            Self::Text(a) if a.is_valid(row) => Some(a.value(row).into()),
            Self::Signed(a) if a.is_valid(row) => Some(a.value(row).into()),
            Self::Sequence(a) if a.is_valid(row) => Some(a.value(row).into()),
            Self::Flag(a) if a.is_valid(row) => Some(a.value(row).into()),
            _ => None,
        }
    }
}

fn append(batch: &RecordBatch, operations: &mut Vec<Value>) -> Result<(), String> {
    let schema = batch.schema();
    let mut names = BTreeSet::new();
    let mut columns = Vec::new();
    for (field, array) in schema.fields().iter().zip(batch.columns()) {
        let name = field.name().as_str();
        if !names.insert(name) {
            return Err(format!("Повторна назва стовпця Arrow «{name}»"));
        }
        columns.push((name, Column::bind(name, array.as_ref())?));
    }
    for name in ["operation_id", "event_id", "kind"] {
        if !names.contains(name) {
            return Err(format!("Бракує стовпця Arrow «{name}»"));
        }
    }

    for row in 0..batch.num_rows() {
        let mut record = Map::new();
        let mut change = Map::new();
        for (name, column) in &columns {
            let Some(value) = column.get(row) else {
                continue;
            };
            let key = (*name).to_owned();
            match *name {
                "event_id" | "operation_id" | "previous" => {
                    record.insert(key, value);
                }
                "rules" => {
                    let rules = rules::parse(value.as_str().ok_or("Очікується рядок JSON")?)?;
                    change.insert(key, rules);
                }
                _ => {
                    change.insert(key, value);
                }
            }
        }
        record.insert("change".into(), Value::Object(change));
        operations.push(Value::Object(record));
    }
    Ok(())
}

pub(super) fn update(
    id: String,
    parent: usize,
    horizon: Time,
    chunks: Vec<RecordBatch>,
) -> Result<Update, String> {
    // Межі транспортних пакетів не впливають на порядок операцій, перевірку
    // конфліктів і номер ревізії. Передаємо рушієві один типізований пакет.
    let mut operations = Vec::new();
    for batch in chunks {
        append(&batch, &mut operations)?;
    }
    let mut data = Map::new();
    data.insert("id".into(), id.into());
    data.insert("parent".into(), parent.into());
    data.insert("horizon".into(), horizon.into());
    data.insert("changes".into(), Value::Array(operations));
    serde_json::from_value(Value::Object(data))
        .map_err(|_| "Неприпустимі поля операції в пакеті Arrow".into())
}
