use crate::evaluator::{State, Track, Tracks};
use crate::journal::Journal;
use crate::model::{Machine, Schema};
use crate::schedule::{Frames, Schedule, schedules};
use crate::{Model, Time};
use rayon::ThreadPool;
use rayon::prelude::*;
use serde::Serialize;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;
use std::time::Instant;

/// Фактичний обсяг обчислень для однієї сутності в обраній ревізії.
#[derive(Debug, Default, Serialize)]
pub struct Work {
    /// Чи використано попередню історію сутності цілком, без жодного обчислення.
    pub skipped: bool,
    /// Перша мить розбіжності вхідних даних або залежностей.
    pub first_change: Option<Time>,
    /// Час останньої контрольної точки перед першою зміною.
    pub restored: Option<Time>,
    /// Моменти, для яких обчислено переходи, зокрема перевірено таймер.
    pub evaluated: Vec<Time>,
    /// Кількість контрольних точок після збіжності, використаних без обчислень.
    pub reused_suffix: usize,
}

/// Тривалості етапів у наносекундах. Ці виміри не впливають на стан історії.
#[derive(Default, Debug, Serialize)]
pub struct Timing {
    /// Підготовка журналу, зокрема копіювання його індексів.
    pub journal_ns: u128,
    /// Побудова розкладу для сутностей, яких можуть стосуватися зміни.
    pub schedule_ns: u128,
    /// Сума тривалостей побудови вхідних даних на всіх потоках.
    pub frames_ns: u128,
    /// Час від початку обробки рівнів до збирання результатів включно.
    /// Охоплює паралельну побудову вхідних даних.
    pub levels_ns: u128,
}

pub(crate) struct Timeline {
    pub tracks: Tracks,
    pub work: BTreeMap<String, Work>,
    pub timing: Timing,
}

struct Job<'a> {
    name: &'a str,
    machine: &'a Machine,
    old: Option<&'a Arc<Track>>,
    schedule: Schedule,
    skip: bool,
}

struct Outcome<'a> {
    name: &'a str,
    track: Arc<Track>,
    work: Work,
    frames_ns: u128,
    changed: bool,
}

impl<'a> Job<'a> {
    fn run(
        self,
        schema: &Schema,
        tracks: &Tracks,
        horizon: Time,
    ) -> Result<Outcome<'a>, &'static str> {
        if let Some(old) = self.old
            && self.skip
        {
            return Ok(Outcome {
                name: self.name,
                track: old.clone(),
                work: Work {
                    skipped: true,
                    ..Work::default()
                },
                frames_ns: 0,
                changed: false,
            });
        }
        let start = Instant::now();
        let frames = self.schedule.frames(
            self.machine,
            tracks,
            horizon,
            self.old.map(|track| &track.frames),
        );
        let frames_ns = start.elapsed().as_nanos();
        let (track, work) = evaluate(schema, self.machine, horizon, frames, self.old)?;
        // Споживач читає лише вихідний стан. Розбіжність у внутрішньому
        // таймері важлива для збіжності, але сама собою не змінює цей стан.
        let changed = !work.skipped
            && self.old.is_some_and(|previous| {
                previous.outputs != track.outputs
                    || track
                        .outputs
                        .iter()
                        .any(|&at| previous.at(at).signal != track.at(at).signal)
            });
        Ok(Outcome {
            name: self.name,
            track,
            work,
            frames_ns,
            changed,
        })
    }
}

pub(crate) fn replay(
    model: &Model,
    journal: &Journal,
    horizon: Time,
    prior: Option<&Timeline>,
    pool: Option<&ThreadPool>,
) -> Result<Timeline, &'static str> {
    let start = Instant::now();
    // До обчислення виходів відомі лише можливі шляхи поширення змін.
    // Враховуємо всі дозволені зв’язки. Старі й нові адресати перенесених
    // подій уже є в журналі. Для решти сутностей розклад не будуємо.
    let affected = prior.map(|_| {
        let mut names = journal.touched.clone();
        for name in model.order() {
            let machine = &model.schema.machines[name];
            if !machine.sources.is_disjoint(&names) || !machine.links.is_disjoint(&names) {
                names.insert(name.clone());
            }
        }
        names
    });
    let mut schedules = schedules(journal, affected.as_ref())?;
    let mut timing = Timing {
        schedule_ns: start.elapsed().as_nanos(),
        ..Timing::default()
    };
    let start = Instant::now();
    let mut tracks = Tracks::new();
    let mut work = BTreeMap::new();
    let mut changed_outputs = BTreeSet::new();

    for level in &model.levels {
        let mut jobs = Vec::with_capacity(level.len());
        for name in level {
            let machine = model.machine(name)?;
            jobs.push(Job {
                name,
                machine,
                old: prior.map(|p| &p.tracks[name]),
                schedule: schedules.remove(name).unwrap_or_default(),
                skip: !journal.touched.contains(name)
                    && machine.sources.is_disjoint(&changed_outputs)
                    && machine.links.is_disjoint(&changed_outputs),
            });
        }

        // Потоки читають лише завершені рівні. Збираємо всі результати в
        // порядку завдань, щоб і вибір першої помилки не залежав від потоків.
        let outcomes: Vec<_> = if let Some(pool) = pool
            && jobs.len() > 1
        {
            pool.install(|| {
                jobs.into_par_iter()
                    .map(|job| job.run(&model.schema, &tracks, horizon))
                    .collect()
            })
        } else {
            jobs.into_iter()
                .map(|job| job.run(&model.schema, &tracks, horizon))
                .collect()
        };
        for outcome in outcomes {
            let result = outcome?;
            if result.changed {
                changed_outputs.insert(result.name.to_owned());
            }
            timing.frames_ns += result.frames_ns;
            tracks.insert(result.name.to_owned(), result.track);
            work.insert(result.name.to_owned(), result.work);
        }
    }
    timing.levels_ns = start.elapsed().as_nanos();
    Ok(Timeline {
        tracks,
        work,
        timing,
    })
}

// Порівнюємо обидва набори меж. Перенесення чи вилучення події може
// змінити стан раніше за перший запис у новому розкладі.
fn impact(old: &Frames, new: &Frames) -> Option<(Time, Time)> {
    // Обидві послідовності вже впорядковані. Спільні початок і кінець
    // пропускаємо без повторного пошуку кожної межі за ключем.
    let first = mismatch(old.iter(), new.iter(), Time::min)?;
    let last = mismatch(old.iter().rev(), new.iter().rev(), Time::max)?;
    Some((first, last))
}

fn mismatch<'a>(
    mut before: impl Iterator<Item = (&'a Time, &'a crate::schedule::Frame)>,
    mut after: impl Iterator<Item = (&'a Time, &'a crate::schedule::Frame)>,
    boundary: fn(Time, Time) -> Time,
) -> Option<Time> {
    loop {
        match (before.next(), after.next()) {
            (Some(a), Some(b)) if a == b => continue,
            (Some((&a, _)), Some((&b, _))) => return Some(boundary(a, b)),
            (Some((&at, _)), None) | (None, Some((&at, _))) => return Some(at),
            (None, None) => return None,
        }
    }
}

fn evaluate(
    schema: &Schema,
    machine: &Machine,
    horizon: Time,
    frames: Frames,
    old: Option<&Arc<Track>>,
) -> Result<(Arc<Track>, Work), &'static str> {
    let mut work = Work::default();
    let (first, last) = if let Some(track) = old {
        let Some((first, last)) = impact(&track.frames, &frames) else {
            work.skipped = true;
            return Ok((track.clone(), work));
        };
        work.first_change = Some(first);
        (first, last)
    } else {
        (Time::MIN, Time::MAX)
    };

    let initial = State::initial(machine);
    let mut state = initial.clone();
    let mut steps = BTreeMap::new();
    let mut outputs = BTreeSet::new();
    if let Some(track) = old {
        steps.extend(
            track
                .steps
                .range(..first)
                .map(|(&at, step)| (at, step.clone())),
        );
        outputs.extend(track.outputs.range(..first));
        if let Some((&at, step)) = steps.last_key_value() {
            work.restored = Some(at);
            state = step.state.clone();
        }
    }
    let mut inputs = frames.range(first..).peekable();
    loop {
        let next = inputs.peek().map(|&(&at, _)| at);
        let Some(at) = next.into_iter().chain(state.deadline()).min() else {
            break;
        };
        if at > horizon {
            break;
        }
        let frame = if next == Some(at) {
            inputs.next().map(|(_, frame)| frame)
        } else {
            None
        };
        let before = state.signal.clone();
        let step = state.step(schema, machine, at, frame)?;
        work.evaluated.push(at);
        if before != state.signal {
            outputs.insert(at);
        }
        steps.insert(at, Arc::new(step));

        // Момент збіжності вже належить новій історії. Після останньої
        // розбіжності всі подальші вхідні дані та залежності однакові.
        // Повна рівність станів гарантує також однакові майбутні таймери.
        if at >= last
            && let Some(track) = old
            && track.steps.get(&at).is_some_and(|s| s.state == state)
        {
            let suffix = (Excluded(at), Unbounded);
            let prefix_len = steps.len();
            steps.extend(track.steps.range(suffix).map(|(&t, s)| (t, s.clone())));
            outputs.extend(track.outputs.range(suffix));
            work.reused_suffix = steps.len() - prefix_len;
            break;
        }
    }
    Ok((
        Arc::new(Track {
            frames,
            initial,
            steps,
            outputs,
        }),
        work,
    ))
}
