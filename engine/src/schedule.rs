use crate::Time;
use crate::evaluator::{Signal, Tracks};
use crate::journal::{Action, Journal, Registered, Version};
use crate::model::Machine;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Field {
    Input,
    Rules,
    Parameter(String),
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub(crate) struct Member {
    pub source: String,
    pub version: Version,
}

#[derive(Default)]
pub(crate) struct Schedule {
    writes: BTreeMap<(Time, Field, u64), Arc<Registered>>,
    starts: BTreeMap<Time, Vec<Member>>,
    ends: BTreeMap<Time, Vec<String>>,
}

#[derive(Clone, Default, Debug, Eq, PartialEq)]
pub(crate) struct Frame {
    pub writes: Vec<Arc<Registered>>,
    pub members: Arc<BTreeMap<String, Member>>,
    pub sources: Arc<BTreeMap<String, Signal>>,
}

pub(crate) type Frames = BTreeMap<Time, Frame>;

pub(crate) fn schedules(
    journal: &Journal,
    affected: Option<&BTreeSet<String>>,
) -> Result<BTreeMap<String, Schedule>, &'static str> {
    let mut by_target = BTreeMap::<String, Schedule>::new();
    for item in journal.active(affected) {
        let (entity, at, field, sequence) = match &item.action {
            Action::Fact {
                entity,
                at,
                sequence,
                ..
            }
            | Action::Reset {
                entity,
                at,
                sequence,
            } => (entity, *at, Field::Input, *sequence),
            Action::Rules {
                entity,
                at,
                sequence,
                ..
            } => (entity, *at, Field::Rules, *sequence),
            Action::Parameter {
                entity,
                at,
                sequence,
                name,
                ..
            } => (entity, *at, Field::Parameter(name.clone()), *sequence),
            Action::Link {
                source,
                target,
                from,
                to,
            } => {
                let schedule = by_target.entry(target.clone()).or_default();
                schedule.starts.entry(*from).or_default().push(Member {
                    source: source.clone(),
                    version: item.version.clone(),
                });
                if let Some(end) = to {
                    schedule
                        .ends
                        .entry(*end)
                        .or_default()
                        .push(item.version.event.clone());
                }
                continue;
            }
            Action::Retract {} => unreachable!(),
        };
        let writes = &mut by_target.entry(entity.clone()).or_default().writes;
        if let Some(other) = writes.insert((at, field, sequence), item.clone())
            && other.action != item.action
        {
            return Err("Записи з однаковими часом і порядковим номером мають різні значення");
        }
    }
    Ok(by_target)
}

impl Schedule {
    pub fn frames(
        mut self,
        machine: &Machine,
        tracks: &Tracks,
        horizon: Time,
        prior: Option<&Frames>,
    ) -> Frames {
        // Спершу перевірено всі збіги номерів. Тепер для кожного поля
        // залишаємо останній запис, навіть якщо події надійшли в іншому порядку.
        let mut winners = BTreeMap::new();
        for ((at, field, _), write) in self.writes {
            if at <= horizon {
                winners.insert((at, field), write);
            }
        }
        let mut frames = Frames::new();
        for ((at, _), write) in winners {
            frames.entry(at).or_default().writes.push(write);
        }
        if machine.sources.is_empty() && machine.links.is_empty() {
            return frames;
        }
        let mut boundaries: BTreeSet<_> = self
            .starts
            .keys()
            .chain(self.ends.keys())
            .copied()
            .collect();
        for source in machine.sources.union(&machine.links) {
            boundaries.extend(&tracks[source].outputs);
        }
        boundaries.extend(frames.keys());
        let mut members = Arc::new(BTreeMap::new());
        for at in boundaries.into_iter().take_while(|&at| at <= horizon) {
            // Інтервали зв’язків напіввідкриті. Склад групи на межі вже
            // враховує видалені та додані зв’язки, навіть за рівних значень.
            let mut needed = frames.contains_key(&at);
            if let Some(ends) = self.ends.remove(&at) {
                for key in ends {
                    Arc::make_mut(&mut members).remove(&key);
                }
                needed = true;
            }
            if let Some(starts) = self.starts.remove(&at) {
                for member in starts {
                    Arc::make_mut(&mut members).insert(member.version.event.clone(), member);
                }
                needed = true;
            }
            let names = machine
                .sources
                .iter()
                .chain(members.values().map(|m| &m.source));
            if !needed && !names.clone().any(|name| tracks[name].outputs.contains(&at)) {
                continue;
            }
            let frame = frames.entry(at).or_default();
            frame.members = members.clone();
            // За незмінної схеми й однакового складу зв’язків набір джерел
            // той самий. Порівнюємо повні вихідні стани разом із часом входу.
            // Спільні дані лишаються незмінними в усіх контрольних точках.
            if let Some(old) = prior.and_then(|frames| frames.get(&at))
                && old.members == members
                && names
                    .clone()
                    .all(|name| old.sources[name] == tracks[name].at(at).signal)
            {
                frame.sources = old.sources.clone();
                continue;
            }
            let sources = Arc::make_mut(&mut frame.sources);
            for name in names {
                sources.insert(name.clone(), tracks[name].at(at).signal.clone());
            }
        }
        frames
    }
}
