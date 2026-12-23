use crate::evaluator::Track;
use crate::journal::{Journal, Update};
use crate::replay::{Timeline, Work, replay};
use crate::{Entity, Model, Observation, Time};
use rayon::{ThreadPool, ThreadPoolBuilder};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Instant;

/// Додавання вхідної події або повна заміна її попередньої версії.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    /// Унікальний ідентифікатор операції. Повторно використовуйте його лише для тих самих даних.
    pub operation_id: String,
    /// Сталий ідентифікатор події, спільний для всіх її версій.
    pub event_id: String,
    /// Ідентифікатор операції, що створила чинну версію події, або `None` для нової події.
    pub previous: Option<String>,
    /// Вхідна сутність A або D.
    pub entity: Entity,
    /// Мить, з якої діє зміна.
    pub at: Time,
    /// Для однієї сутності в одну мить діє запис із найбільшим порядковим номером.
    /// За однакових номерів значення мають збігатися.
    pub sequence: u64,
    /// Нове значення активності сутності.
    pub on: bool,
}

/// Неподільний пакет змін. Порожній пакет дає змогу продовжити обчислення без нових подій.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Batch {
    /// Ідентифікатор пакета, який клієнт зберігає для повторних спроб.
    pub id: String,
    /// Очікуваний номер поточної ревізії або нуль для першого запису.
    pub parent: usize,
    /// Остання мить, для якої слід обчислити стан, включно зі змінами в цю мить.
    pub horizon: Time,
    /// Щонайбільше одна нова версія кожної події. Порядок надходження не має значення.
    pub changes: Vec<Change>,
}

struct Revision {
    batch: Update,
    timeline: Timeline,
}

/// Історія в пам’яті з незмінною схемою. Нумерація ревізій починається з одиниці.
#[derive(Clone)]
pub struct History {
    id: String,
    model: Model,
    revisions: Vec<Arc<Revision>>,
    journal: Arc<Journal>,
    pool: Option<Arc<ThreadPool>>,
    receipts: BTreeMap<String, usize>,
}

impl History {
    /// Створює історію для моделі A–D із затримкою в мікросекундах.
    pub fn new(id: String, delay: i64) -> Result<Self, &'static str> {
        Self::with_model(id, Model::delayed(delay)?)
    }

    /// Створює порожню історію за перевіреною моделлю.
    pub fn with_model(id: String, model: Model) -> Result<Self, &'static str> {
        if id.is_empty() {
            return Err("Ідентифікатор історії не може бути порожнім");
        }
        Ok(Self {
            id,
            model,
            revisions: Vec::new(),
            journal: Arc::default(),
            pool: None,
            receipts: BTreeMap::new(),
        })
    }

    /// Обмежує кількість робочих потоків. Один потік означає послідовне виконання.
    /// Якщо створити пул не вдалося, попередні налаштування зберігаються.
    pub fn set_workers(&mut self, workers: usize) -> Result<(), &'static str> {
        self.pool = match workers {
            0 => return Err("Кількість потоків має бути додатною"),
            1 => None,
            n if n > rayon::max_num_threads() => return Err("Забагато робочих потоків"),
            n => Some(Arc::new(
                ThreadPoolBuilder::new()
                    .num_threads(n)
                    .build()
                    .map_err(|_| "Не вдалося створити пул потоків")?,
            )),
        };
        Ok(())
    }

    /// Сталий ідентифікатор, заданий під час створення історії.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Номер останньої опублікованої ревізії або нуль для порожньої історії.
    pub fn head(&self) -> usize {
        self.revisions.len()
    }

    /// Записує пакет логічних значень і повертає номер ревізії.
    pub fn commit(&mut self, batch: Batch) -> Result<usize, &'static str> {
        self.apply(batch.into())
    }

    /// Записує зміни однією ревізією. Повторний запис того самого пакета
    /// повертає початковий номер ревізії. У разі помилки історія не змінюється.
    pub fn apply(&mut self, mut update: Update) -> Result<usize, &'static str> {
        update.canonicalize()?;
        if let Some(&receipt) = self.receipts.get(&update.id) {
            return if self.revisions[receipt - 1].batch == update {
                Ok(receipt)
            } else {
                Err("Пакет із таким ідентифікатором уже містить інші дані")
            };
        }
        if update.parent != self.head() {
            return Err("Номер поточної ревізії не збігається з очікуваним");
        }
        let start = Instant::now();
        let staged = self.journal.stage(&self.model, &update)?;
        let journal_ns = start.elapsed().as_nanos();
        // За іншої тривалості обчисленого періоду попередній розклад
        // не покриває тієї самої множини моментів. Виконуємо повне відтворення.
        let prior = self
            .revisions
            .last()
            .filter(|r| r.batch.horizon == update.horizon)
            .map(|r| &r.timeline);
        let mut timeline = replay(
            &self.model,
            &staged,
            update.horizon,
            prior,
            self.pool.as_deref(),
        )?;
        timeline.timing.journal_ns = journal_ns;

        // Усі перевірки завершено. До цього моменту ні журнал, ні результати
        // не змінювалися, тож невдала спроба не залишає запису про успіх.
        self.journal = Arc::new(staged);
        self.receipts.insert(update.id.clone(), self.head() + 1);
        self.revisions.push(Arc::new(Revision {
            batch: update,
            timeline,
        }));
        Ok(self.head())
    }

    fn revision(&self, revision: Option<usize>) -> Result<&Revision, &'static str> {
        revision
            .unwrap_or(self.head())
            .checked_sub(1)
            .and_then(|index| self.revisions.get(index))
            .map(Arc::as_ref)
            .ok_or("Такої ревізії немає")
    }

    fn track(&self, name: &str, revision: Option<usize>) -> Result<&Track, &'static str> {
        self.revision(revision)?
            .timeline
            .tracks
            .get(name)
            .map(|t| t.as_ref())
            .ok_or("Такої сутності в моделі немає")
    }

    /// Повертає стан після всіх змін у задану мить. За відсутності номера
    /// ревізії читає останню опубліковану ревізію.
    pub fn query(
        &self,
        entity: Entity,
        at: Time,
        revision: Option<usize>,
    ) -> Result<Observation, &'static str> {
        self.observe(entity.name(), at, revision)
    }

    /// Повертає ознаки активності й час спрацювання таймера за назвою сутності.
    /// Якщо час виходить за межі обчисленого періоду, повертає помилку.
    pub fn observe(
        &self,
        name: &str,
        at: Time,
        revision: Option<usize>,
    ) -> Result<Observation, &'static str> {
        let snapshot = self.revision(revision)?;
        if at > snapshot.batch.horizon {
            return Err("Для цієї миті стан ще не обчислено");
        }
        Ok(self.track(name, revision)?.at(at).observation())
    }

    /// Повертає інтервали активності. Початок належить інтервалу, кінець — ні.
    pub fn intervals(
        &self,
        entity: Entity,
        revision: Option<usize>,
    ) -> Result<Vec<(Time, Option<Time>)>, &'static str> {
        self.intervals_for(entity.name(), revision)
    }

    /// Читає інтервали за назвою сутності. Відсутня кінцева межа означає,
    /// що сутність залишалася активною на момент завершення обчислень.
    pub fn intervals_for(
        &self,
        name: &str,
        revision: Option<usize>,
    ) -> Result<Vec<(Time, Option<Time>)>, &'static str> {
        Ok(self.track(name, revision)?.intervals())
    }

    /// Повертає хронологію станів і пояснення переходів у форматі JSON.
    pub fn trace_json(&self, name: &str, revision: Option<usize>) -> Result<String, &'static str> {
        let steps = self
            .track(name, revision)?
            .steps
            .values()
            .collect::<Vec<_>>();
        serde_json::to_string(&steps).map_err(|_| "Не вдалося записати хронологію у форматі JSON")
    }

    /// Повертає стан автомата, таймер, значення входів і версії правил у форматі JSON.
    pub fn state_json(
        &self,
        name: &str,
        at: Time,
        revision: Option<usize>,
    ) -> Result<String, &'static str> {
        if at > self.revision(revision)?.batch.horizon {
            return Err("Для цієї миті стан ще не обчислено");
        }
        serde_json::to_string(self.track(name, revision)?.at(at))
            .map_err(|_| "Не вдалося записати стан у форматі JSON")
    }

    /// Повертає проміжки, на яких повні стани відрізняються у двох ревізіях.
    /// Порівнює лише спільний обчислений період. Відсутня кінцева межа
    /// означає, що відмінність зберігається до останньої спільної миті включно.
    pub fn differences(
        &self,
        name: &str,
        before: usize,
        after: usize,
    ) -> Result<Vec<(Time, Option<Time>)>, &'static str> {
        let horizon = self
            .revision(Some(before))?
            .batch
            .horizon
            .min(self.revision(Some(after))?.batch.horizon);
        let old = self.track(name, Some(before))?;
        let new = self.track(name, Some(after))?;
        let boundaries: BTreeSet<_> = old.steps.keys().chain(new.steps.keys()).copied().collect();
        let mut result = Vec::new();
        let mut start = None;
        for at in boundaries.into_iter().take_while(|&at| at <= horizon) {
            if old.at(at) != new.at(at) {
                start.get_or_insert(at);
            } else if let Some(from) = start.take() {
                result.push((from, Some(at)));
            }
        }
        if let Some(from) = start {
            result.push((from, None));
        }
        Ok(result)
    }

    /// Повертає впорядкований пакет змін опублікованої ревізії.
    pub fn update(&self, revision: Option<usize>) -> Result<&Update, &'static str> {
        Ok(&self.revision(revision)?.batch)
    }

    /// Повертає фактичний обсяг роботи під час створення ревізії.
    pub fn work(&self, revision: Option<usize>) -> Result<&BTreeMap<String, Work>, &'static str> {
        Ok(&self.revision(revision)?.timeline.work)
    }

    /// Повертає виміряні тривалості етапів останнього обчислення цієї ревізії.
    pub fn timing(&self, revision: Option<usize>) -> Result<&crate::Timing, &'static str> {
        Ok(&self.revision(revision)?.timeline.timing)
    }

    /// Заново відтворює обрану ревізію без контрольних точок і звіряє
    /// кожен стан, перехід, пояснення та межу інтервалу. Не змінює історію.
    pub fn verify_full(&self, revision: Option<usize>) -> Result<bool, &'static str> {
        let snapshot = self.revision(revision)?;
        let mut journal = Journal::default();
        for entry in &self.revisions[..=snapshot.batch.parent] {
            journal = journal.stage(&self.model, &entry.batch)?;
        }
        let full = replay(&self.model, &journal, snapshot.batch.horizon, None, None)?;
        Ok(full.tracks.iter().all(|(name, track)| {
            let saved = &snapshot.timeline.tracks[name];
            saved.steps == track.steps
                && saved.outputs == track.outputs
                && saved.intervals() == track.intervals()
        }))
    }
}
