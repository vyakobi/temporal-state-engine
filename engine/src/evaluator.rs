use crate::expression::{Context, Expr, Value};
use crate::journal::{Action, Version};
use crate::model::{Machine, Rule, Schema};
use crate::schedule::{Frame, Frames, Member};
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

/// Час у мікросекундах від початку епохи Unix (UTC).
pub type Time = i64;

/// Сутності вбудованої моделі із затримкою.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub enum Entity {
    /// Вхідна сутність, від якої залежить запуск таймера.
    A,
    /// Стає активною із затримкою, а втрачає активність одночасно з A.
    B,
    /// Активна тоді й лише тоді, коли активна B. Власного таймера не має.
    C,
    /// Незалежна вхідна сутність.
    D,
}

/// Стан після всіх змін у задану мить.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct Observation {
    /// Початок інтервалу активності або `None`, якщо сутність неактивна.
    pub on_since: Option<Time>,
    /// Запланований час спрацювання таймера, в інших випадках — `None`.
    pub deadline: Option<Time>,
}

impl Entity {
    pub(crate) fn name(self) -> &'static str {
        match self {
            Self::A => "A",
            Self::B => "B",
            Self::C => "C",
            Self::D => "D",
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Signal {
    pub state: String,
    pub entered: Option<Time>,
    pub on_since: Option<Time>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct Pending {
    due: Time,
    armed: Time,
    rules: Option<Version>,
    priority: i32,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct State {
    pub signal: Signal,
    timer: Option<Pending>,
    input: Option<Value>,
    input_version: Option<Version>,
    parameters: BTreeMap<String, Value>,
    parameter_versions: BTreeMap<String, Version>,
    #[serde(skip)]
    rules: Arc<Vec<Rule>>,
    rule_version: Option<Version>,
    members: Arc<BTreeMap<String, Member>>,
    sources: Arc<BTreeMap<String, Signal>>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct Transition {
    from: String,
    to: String,
    priority: Option<i32>,
    condition: Option<Expr>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Step {
    pub at: Time,
    pub state: State,
    transition: Option<Transition>,
    expired: Option<Pending>,
    writes: Vec<Version>,
}

impl State {
    pub fn initial(machine: &Machine) -> Self {
        Self {
            signal: Signal {
                state: machine.initial.clone(),
                entered: None,
                on_since: None,
            },
            timer: None,
            input: None,
            input_version: None,
            parameters: machine.parameters.clone(),
            parameter_versions: BTreeMap::new(),
            rules: Arc::new(machine.rules.clone()),
            rule_version: None,
            members: Arc::default(),
            sources: Arc::default(),
        }
    }

    pub fn observation(&self) -> Observation {
        Observation {
            on_since: self.signal.on_since,
            deadline: self.timer.as_ref().map(|t| t.due),
        }
    }

    pub fn deadline(&self) -> Option<Time> {
        self.timer.as_ref().map(|timer| timer.due)
    }

    fn apply(&mut self, frame: &Frame) -> bool {
        self.sources.clone_from(&frame.sources);
        self.members.clone_from(&frame.members);
        let mut reset = false;
        for write in &frame.writes {
            match &write.action {
                Action::Fact { value, .. } => {
                    self.input = Some(*value);
                    self.input_version = Some(write.version.clone());
                }
                Action::Reset { .. } => {
                    self.input = None;
                    self.input_version = None;
                    reset = true;
                }
                Action::Rules { rules, .. } => {
                    self.rules = rules.clone();
                    self.rule_version = Some(write.version.clone());
                }
                Action::Parameter { name, value, .. } => {
                    self.parameters.insert(name.clone(), *value);
                    self.parameter_versions
                        .insert(name.clone(), write.version.clone());
                }
                _ => unreachable!(),
            }
        }
        reset
    }

    fn select(&self, schema: &Schema, due: bool) -> Result<Option<&Rule>, &'static str> {
        let sources = self
            .sources
            .iter()
            .map(|(name, s)| (name.clone(), s.on_since.is_some()))
            .collect();
        let linked = self
            .members
            .values()
            .map(|m| (m.source.clone(), self.sources[&m.source].on_since.is_some()))
            .collect();
        let ctx = Context {
            input: self.input,
            due,
            parameters: &self.parameters,
            sources: &sources,
            linked: &linked,
            decimal: schema.decimal,
        };
        // Компілятор упорядкував правила за пріоритетом. Після першого
        // збігу не обчислюємо жодної іншої умови в цю мить.
        for rule in self.rules.iter().filter(|r| r.from == self.signal.state) {
            if rule.when.matches(&ctx, schema.missing)? {
                return Ok(Some(rule));
            }
        }
        Ok(None)
    }

    fn advance(
        &mut self,
        machine: &Machine,
        at: Time,
        rule: &Rule,
    ) -> Result<Transition, &'static str> {
        let from = self.signal.state.clone();
        let on_since = machine
            .active
            .contains(&rule.to)
            .then_some(self.signal.on_since.unwrap_or(at));
        self.signal = Signal {
            state: rule.to.clone(),
            entered: Some(at),
            on_since,
        };
        // Кожен перехід скасовує таймер попереднього стану, навіть якщо
        // новий таймер має спрацювати тієї самої миті, що й попередній.
        self.timer = if let Some(timer) = &rule.timer {
            Some(Pending {
                due: timer.deadline(at)?,
                armed: at,
                rules: self.rule_version.clone(),
                priority: rule.priority,
            })
        } else {
            None
        };
        Ok(Transition {
            from,
            to: rule.to.clone(),
            priority: Some(rule.priority),
            condition: Some(rule.when.clone()),
        })
    }

    pub fn step(
        &mut self,
        schema: &Schema,
        machine: &Machine,
        at: Time,
        frame: Option<&Frame>,
    ) -> Result<Step, &'static str> {
        let reset = frame.is_some_and(|f| self.apply(f));
        let expired = if self.deadline() == Some(at) {
            self.timer.take()
        } else {
            None
        };
        let transition = if reset {
            let from = self.signal.state.clone();
            self.signal = Signal {
                state: machine.initial.clone(),
                entered: None,
                on_since: None,
            };
            self.timer = None;
            Some(Transition {
                from,
                to: machine.initial.clone(),
                priority: None,
                condition: None,
            })
        } else if let Some(rule) = self.select(schema, expired.is_some())?.cloned() {
            Some(self.advance(machine, at, &rule)?)
        } else {
            None
        };
        let writes = frame
            .into_iter()
            .flat_map(|f| f.writes.iter())
            .map(|w| w.version.clone())
            .collect();
        Ok(Step {
            at,
            state: self.clone(),
            transition,
            expired,
            writes,
        })
    }
}

pub(crate) type Tracks = BTreeMap<String, Arc<Track>>;

pub(crate) struct Track {
    pub frames: Frames,
    pub initial: State,
    pub steps: BTreeMap<Time, Arc<Step>>,
    pub outputs: BTreeSet<Time>,
}

impl Track {
    pub fn at(&self, at: Time) -> &State {
        self.steps
            .range(..=at)
            .next_back()
            .map_or(&self.initial, |(_, step)| &step.state)
    }

    pub fn intervals(&self) -> Vec<(Time, Option<Time>)> {
        let mut spans = Vec::new();
        let mut start = None;
        for (at, step) in &self.steps {
            let current = step.state.signal.on_since;
            if current.is_none()
                && let Some(from) = start
            {
                spans.push((from, Some(*at)));
            }
            start = current;
        }
        if let Some(from) = start {
            spans.push((from, None));
        }
        spans
    }
}
