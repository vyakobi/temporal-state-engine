use crate::Time;
use crate::expression::{Decimal, Expr, Kind, Missing, Value};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

/// Перевірена модель. Схема та порядок залежностей незмінні протягом усієї історії.
#[derive(Clone, Debug)]
pub struct Model {
    pub(crate) schema: Schema,
    pub(crate) order: Vec<String>,
    pub(crate) levels: Vec<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Schema {
    version: u32,
    pub decimal: Decimal,
    pub missing: Missing,
    pub machines: BTreeMap<String, Machine>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Machine {
    pub initial: String,
    pub states: BTreeSet<String>,
    pub active: BTreeSet<String>,
    pub input: Option<Kind>,
    #[serde(default)]
    pub parameters: BTreeMap<String, Value>,
    #[serde(default)]
    pub sources: BTreeSet<String>,
    #[serde(default)]
    pub links: BTreeSet<String>,
    pub rules: Vec<Rule>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rule {
    pub from: String,
    pub to: String,
    pub priority: i32,
    pub when: Expr,
    pub timer: Option<Timer>,
}

#[derive(Clone, Debug, Eq, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Timer {
    After(Time),
    At(Time),
}

impl Timer {
    pub fn deadline(&self, at: Time) -> Result<Time, &'static str> {
        let due = match self {
            Self::After(delay) => at.checked_add(*delay),
            Self::At(due) => Some(*due),
        };
        due.filter(|&t| t > at).ok_or(
            "Час спрацювання таймера має бути пізнішим за час переходу й належати діапазону i64",
        )
    }
}

impl Model {
    /// Читає опис моделі у форматі JSON версії 1. Перевіряє типи виразів,
    /// пріоритети переходів і відсутність циклів у графі залежностей.
    pub fn from_json(json: &str) -> Result<Self, String> {
        let schema = serde_json::from_str(json).map_err(|e| {
            format!(
                "Помилка в описі моделі (рядок {}, стовпець {})",
                e.line(),
                e.column()
            )
        })?;
        Self::compile(schema).map_err(String::from)
    }

    /// Повертає повний опис моделі разом із початковими правилами.
    pub fn to_json(&self) -> String {
        serde_json::to_string(&self.schema).expect("Схема містить лише значення JSON")
    }

    /// Порядок обчислення сутностей. Кожне джерело передує всім своїм споживачам.
    pub fn order(&self) -> &[String] {
        &self.order
    }

    pub(crate) fn compile(mut schema: Schema) -> Result<Self, &'static str> {
        if schema.version != 1 || schema.machines.is_empty() {
            return Err("Потрібна модель версії 1 із хоча б однією сутністю");
        }
        schema.decimal.validate()?;
        for (name, machine) in &mut schema.machines {
            if name.is_empty()
                || machine.states.contains("")
                || !machine.states.contains(&machine.initial)
                || !machine.active.is_subset(&machine.states)
                || machine.active.contains(&machine.initial)
            {
                return Err(
                    "Перевірте назву сутності, множину станів і неактивний початковий стан",
                );
            }
            for (key, value) in &machine.parameters {
                if key.is_empty() {
                    return Err("Параметр має мати назву");
                }
                schema.decimal.check(*value)?;
            }
            let mut rules = std::mem::take(&mut machine.rules);
            machine.validate_rules(&mut rules, schema.decimal)?;
            machine.rules = rules;
        }
        Self::plan(schema)
    }

    fn plan(schema: Schema) -> Result<Self, &'static str> {
        // BTreeMap повертає назви в лексикографічному порядку. Тому найменший
        // індекс серед готових вершин відповідає найменшій назві.
        let names: Vec<_> = schema.machines.keys().collect();
        let mut dependents = vec![Vec::new(); names.len()];
        let mut remaining = vec![0usize; names.len()];
        let mut ready = BTreeSet::new();

        for (target, machine) in schema.machines.values().enumerate() {
            // Враховуємо й дозволені тимчасові зв’язки, навіть якщо вони ще
            // не діють. Спільне джерело обох множин утворює лише одне ребро.
            for source in machine.sources.union(&machine.links) {
                let parent = names
                    .binary_search(&source)
                    .map_err(|_| "Невідоме джерело даних")?;
                dependents[parent].push(target);
                remaining[target] += 1;
            }
            if remaining[target] == 0 {
                ready.insert(target);
            }
        }

        let mut order = Vec::with_capacity(names.len());
        let mut depth = vec![0usize; names.len()];
        let mut levels: Vec<Vec<String>> = Vec::new();
        while let Some(node) = ready.pop_first() {
            let level = depth[node];
            if level == levels.len() {
                levels.push(Vec::new());
            }
            levels[level].push(names[node].clone());
            order.push(names[node].clone());

            // Останнє оброблене джерело може лежати на коротшому шляху.
            // Зберігаємо найбільшу глибину й одразу додаємо готову вершину
            // до спільної множини, не чекаючи завершення поточного рівня.
            for &target in &dependents[node] {
                depth[target] = depth[target].max(level + 1);
                remaining[target] -= 1;
                if remaining[target] == 0 {
                    ready.insert(target);
                }
            }
        }
        if order.len() != names.len() {
            return Err("Циклічна залежність між сутностями");
        }
        Ok(Self {
            schema,
            order,
            levels,
        })
    }

    pub(crate) fn machine(&self, name: &str) -> Result<&Machine, &'static str> {
        self.schema
            .machines
            .get(name)
            .ok_or("Такої сутності в моделі немає")
    }

    /// Модель із входами A і D. B активується із затримкою.
    /// C активна тоді й лише тоді, коли активна B, і не має таймера очікування.
    pub fn delayed(delay: Time) -> Result<Self, &'static str> {
        use Expr::*;
        let rule = |from: &str, to: &str, priority, when, timer| Rule {
            from: from.into(),
            to: to.into(),
            priority,
            when,
            timer,
        };
        let binary = |signal: Expr| Machine {
            initial: "off".into(),
            states: BTreeSet::from(["off".into(), "on".into()]),
            active: BTreeSet::from(["on".into()]),
            input: Some(Kind::Bool),
            parameters: BTreeMap::new(),
            sources: BTreeSet::new(),
            links: BTreeSet::new(),
            rules: vec![
                rule("off", "on", 0, signal.clone(), None),
                rule("on", "off", 0, Not(Box::new(signal)), None),
            ],
        };
        let a = binary(Input);
        let mut b = Machine {
            input: None,
            sources: BTreeSet::from(["A".into()]),
            ..binary(Active("A".into()))
        };
        b.states.insert("waiting".into());
        b.rules.retain(|r| r.from == "on");
        b.rules.extend([
            rule(
                "off",
                "waiting",
                0,
                Active("A".into()),
                Some(Timer::After(delay)),
            ),
            rule("waiting", "off", 0, Not(Box::new(Active("A".into()))), None),
            rule("waiting", "on", 1, Due, None),
        ]);
        let c = Machine {
            input: None,
            sources: BTreeSet::from(["B".into()]),
            ..binary(Active("B".into()))
        };
        Self::compile(Schema {
            version: 1,
            decimal: Decimal::default(),
            missing: Missing::Error,
            machines: BTreeMap::from([
                ("A".into(), a.clone()),
                ("B".into(), b),
                ("C".into(), c),
                ("D".into(), a),
            ]),
        })
    }
}

impl Machine {
    pub fn validate_rules(&self, rules: &mut [Rule], decimal: Decimal) -> Result<(), &'static str> {
        rules.sort_by(|a, b| (&a.from, a.priority).cmp(&(&b.from, b.priority)));
        let mut previous = None;
        for rule in rules.iter() {
            if !self.states.contains(&rule.from) || !self.states.contains(&rule.to) {
                return Err("Перехід посилається на невідомий стан");
            }
            if previous == Some((&rule.from, rule.priority)) {
                return Err("Переходи з одного стану мають різнитися за пріоритетом");
            }
            previous = Some((&rule.from, rule.priority));
            if matches!(rule.timer, Some(Timer::After(delay)) if delay <= 0) {
                return Err("Затримка таймера має бути додатною");
            }
            if rule.when.kind(self, decimal)? != Kind::Bool {
                return Err("Умова переходу має бути логічним виразом");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_follow_longest_paths_and_preserve_emission_order() {
        let mut schema = Model::delayed(5).unwrap().schema;
        let input = schema.machines["D"].clone();
        schema.machines.insert("B".into(), input);
        schema
            .machines
            .get_mut("A")
            .unwrap()
            .links
            .insert("D".into());

        // B відкриває шлях до C раніше, ніж D до A. Порядок у межах
        // другого рівня має збігатися з порядком обходу графа.
        let model = Model::compile(schema).unwrap();
        assert_eq!(model.order(), ["B", "C", "D", "A"]);
        assert_eq!(model.levels, [vec!["B", "D"], vec!["C", "A"]]);

        // Коротший шлях від D не змінює глибини C на шляху B → A → C.
        let mut schema = model.schema;
        schema.machines.get_mut("A").unwrap().links = BTreeSet::from(["B".into()]);
        schema.machines.get_mut("C").unwrap().links = BTreeSet::from(["A".into(), "D".into()]);
        let model = Model::compile(schema).unwrap();
        assert_eq!(model.order(), ["B", "A", "D", "C"]);
        assert_eq!(model.levels, [vec!["B", "D"], vec!["A"], vec!["C"]]);
    }
}
