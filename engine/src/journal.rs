use crate::expression::Value;
use crate::model::Rule;
use crate::{Batch, Model, Time};
use imbl::OrdMap;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Operation {
    pub operation_id: String,
    pub event_id: String,
    pub previous: Option<String>,
    pub change: Action,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Action {
    Fact {
        entity: String,
        at: Time,
        sequence: u64,
        value: Value,
    },
    Reset {
        entity: String,
        at: Time,
        sequence: u64,
    },
    Parameter {
        entity: String,
        at: Time,
        sequence: u64,
        name: String,
        value: Value,
    },
    Rules {
        entity: String,
        at: Time,
        sequence: u64,
        rules: Arc<Vec<Rule>>,
    },
    Link {
        source: String,
        target: String,
        from: Time,
        to: Option<Time>,
    },
    // Порожня структура дозволяє перевірити, що скасування не містить
    // додаткових полів. Варіант без структури пропускає їх під час читання.
    Retract {},
}

/// Пакет версій подій, зв’язків, правил і параметрів для однієї ревізії.
#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Update {
    pub(crate) id: String,
    pub(crate) parent: usize,
    pub(crate) horizon: Time,
    pub(crate) changes: Vec<Operation>,
}

impl Update {
    /// Повертає повний пакет для збереження й повторного відтворення.
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("Пакет містить лише значення JSON")
    }

    /// Ідентифікатор пакета для повторного отримання номера ревізії.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Остання мить обчисленого періоду включно.
    pub fn horizon(&self) -> Time {
        self.horizon
    }

    /// Читає пакет JSON з полями `id`, `parent`, `horizon` і `changes`.
    /// Сумісність зі схемою та версії подій перевіряються під час запису.
    pub fn from_json(json: &str) -> Result<Self, String> {
        serde_json::from_str(json).map_err(|e| {
            format!(
                "Помилка в пакеті змін (рядок {}, стовпець {})",
                e.line(),
                e.column()
            )
        })
    }

    pub(crate) fn canonicalize(&mut self) -> Result<(), &'static str> {
        if self.id.is_empty() {
            return Err("Ідентифікатор пакета не може бути порожнім");
        }
        self.changes
            .sort_by(|a, b| a.operation_id.cmp(&b.operation_id));
        self.changes.dedup();
        Ok(())
    }
}

impl From<Batch> for Update {
    fn from(batch: Batch) -> Self {
        let changes = batch
            .changes
            .into_iter()
            .map(|c| Operation {
                operation_id: c.operation_id,
                event_id: c.event_id,
                previous: c.previous,
                change: Action::Fact {
                    entity: c.entity.name().into(),
                    at: c.at,
                    sequence: c.sequence,
                    value: Value::Bool(c.on),
                },
            })
            .collect();
        Self {
            id: batch.id,
            parent: batch.parent,
            horizon: batch.horizon,
            changes,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Version {
    pub event: String,
    pub operation: String,
    pub revision: usize,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct Registered {
    pub version: Version,
    pub action: Action,
}

type Events = OrdMap<Arc<str>, Arc<Registered>>;

#[derive(Default)]
pub(crate) struct Journal {
    // Індекс операцій зберігає також замінені версії для повторних запитів.
    operations: OrdMap<String, Arc<Operation>>,
    current: Events,
    // На відміну від current, цей індекс містить лише чинні події.
    // Обидва індекси посилаються на той самий запис і ключ.
    by_target: OrdMap<String, Events>,
    pub touched: BTreeSet<String>,
}

impl Journal {
    pub fn stage(&self, model: &Model, update: &Update) -> Result<Self, &'static str> {
        // До публікації обидві версії поділяють незмінені вузли дерев.
        // Запис копіює лише спільні вузли на шляху до зміненого ключа.
        // У разі помилки попередня версія залишається доступною читачам.
        let mut staged = Self {
            operations: self.operations.clone(),
            current: self.current.clone(),
            by_target: self.by_target.clone(),
            touched: BTreeSet::new(),
        };
        let mut targets = BTreeSet::new();
        for operation in &update.changes {
            let id = &operation.operation_id;
            let event = &operation.event_id;
            if id.is_empty() || event.is_empty() {
                return Err("Ідентифікатори операції та події не можуть бути порожніми");
            }
            if let Some(prior) = staged.operations.get(id) {
                if prior.as_ref() != operation {
                    return Err("Операцію з таким ідентифікатором уже записано з іншими даними");
                }
                continue;
            }
            if !targets.insert(event) {
                return Err("Пакет містить кілька змін однієї події");
            }
            let previous = self.current.get(event.as_str());
            if previous.map(|p| &p.version.operation) != operation.previous.as_ref() {
                return Err("Чинна версія події не збігається з очікуваною");
            }
            let mut action = operation.change.clone();
            action.validate(model)?;
            if matches!(action, Action::Retract {})
                && previous.is_none_or(|p| matches!(p.action, Action::Retract {}))
            {
                return Err("Скасувати можна лише чинну подію");
            }
            let version = Version {
                event: event.clone(),
                operation: id.clone(),
                revision: update.parent + 1,
            };
            let old_target = previous.and_then(|p| p.action.target());
            staged.register(old_target, Registered { version, action });
            staged
                .operations
                .insert(id.clone(), Arc::new(operation.clone()));
        }
        Ok(staged)
    }

    fn register(&mut self, old_target: Option<&str>, record: Registered) {
        let event: Arc<str> = Arc::from(record.version.event.as_str());
        let record = Arc::new(record);
        let new_target = record.action.target();

        // Після перенесення або скасування подія більше не належить
        // попередній сутності. Її розклад теж потрібно переглянути.
        if let Some(old) = old_target
            && Some(old) != new_target
        {
            self.touched.insert(old.to_owned());
            let events = self
                .by_target
                .get_mut(old)
                .expect("Чинна подія має належати сутності");
            events.remove(&event);
            if events.is_empty() {
                self.by_target.remove(old);
            }
        }
        if let Some(target) = new_target {
            self.touched.insert(target.to_owned());
            if let Some(events) = self.by_target.get_mut(target) {
                events.insert(event.clone(), record.clone());
            } else {
                let events = Events::unit(event.clone(), record.clone());
                self.by_target.insert(target.to_owned(), events);
            }
        }
        // Зберігаємо й версію скасування. Лише посилання на неї дає
        // змогу відновити подію без конфлікту з попередніми змінами.
        self.current.insert(event, record);
    }

    pub fn active(
        &self,
        affected: Option<&BTreeSet<String>>,
    ) -> Box<dyn Iterator<Item = &Arc<Registered>> + '_> {
        let Some(names) = affected else {
            // Для повного відтворення читаємо всі чинні версії безпосередньо.
            return Box::new(
                self.current
                    .values()
                    .filter(|r| r.action.target().is_some()),
            );
        };

        // Зливаємо впорядковані послідовності за ідентифікатором події.
        // У черзі є щонайбільше одна подія кожної сутності. Кожна подія
        // належить лише одній сутності, тому ключі не повторюються.
        let mut pending = BTreeMap::new();
        for name in names {
            if let Some(events) = self.by_target.get(name) {
                let mut stream = events.iter();
                if let Some((key, item)) = stream.next() {
                    pending.insert(key, (item, stream));
                }
            }
        }
        Box::new(std::iter::from_fn(move || {
            let (_, (item, mut stream)) = pending.pop_first()?;
            if let Some((key, next)) = stream.next() {
                pending.insert(key, (next, stream));
            }
            Some(item)
        }))
    }
}

impl Action {
    pub(crate) fn target(&self) -> Option<&str> {
        match self {
            Self::Fact { entity, .. }
            | Self::Reset { entity, .. }
            | Self::Parameter { entity, .. }
            | Self::Rules { entity, .. } => Some(entity),
            Self::Link { target, .. } => Some(target),
            Self::Retract {} => None,
        }
    }

    fn validate(&mut self, model: &Model) -> Result<(), &'static str> {
        let decimal = model.schema.decimal;
        match self {
            Self::Fact { entity, value, .. } => {
                if model.machine(entity)?.input != Some(value.kind()) {
                    return Err("Тип вхідного значення не відповідає схемі");
                }
                decimal.check(*value)?;
            }
            Self::Parameter {
                entity,
                name,
                value,
                ..
            } => {
                if model
                    .machine(entity)?
                    .parameters
                    .get(name)
                    .map(|v| v.kind())
                    != Some(value.kind())
                {
                    return Err("Назва або тип параметра не відповідає схемі");
                }
                decimal.check(*value)?;
            }
            Self::Rules { entity, rules, .. } => {
                model
                    .machine(entity)?
                    .validate_rules(Arc::make_mut(rules).as_mut_slice(), decimal)?;
            }
            Self::Link {
                source,
                target,
                from,
                to,
            } => {
                if !model.machine(target)?.links.contains(source) {
                    return Err("Модель не дозволяє такого зв’язку");
                }
                if to.is_some_and(|end| end <= *from) {
                    return Err("Кінець інтервалу зв’язку має бути пізнішим за початок");
                }
            }
            Self::Reset { entity, .. } => {
                model.machine(entity)?;
            }
            Self::Retract {} => {}
        }
        Ok(())
    }
}
