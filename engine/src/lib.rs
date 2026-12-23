//! Відтворення станів за часом дії подій та ревізіями історії.
//!
//! [History] обчислює стани до заданої миті включно за схемою [Model].
//! У вбудованій моделі події задають стани A та D. Якщо A безперервно активна протягом
//! заданого часу, B стає активною. C активна тоді й лише тоді, коли активна B.
//! Поки B очікує на спрацювання таймера, C залишається неактивною.
//! Для читання стану та інтервалів активності скористайтеся методами
//! [History::query] і [History::intervals].
//!
//! У прикладі після виправлення початку активності A зміщується
//! запланований час спрацювання таймера B. Попередня ревізія доступна й далі.
//!
//! ```
//! use temporal_state_engine::{Batch, Change, Entity, History};
//!
//! # fn main() -> Result<(), &'static str> {
//! let mut history = History::new("A".into(), 5)?;
//! let start = Change {
//!     operation_id: "first".into(),
//!     event_id: "start".into(),
//!     previous: None,
//!     entity: Entity::A,
//!     at: 1,
//!     sequence: 0,
//!     on: true,
//! };
//! let batch = Batch {
//!     id: "one".into(),
//!     parent: 0,
//!     horizon: 12,
//!     changes: vec![start.clone()],
//! };
//! history.commit(batch)?;
//! let moved = Change {
//!     operation_id: "second".into(),
//!     previous: Some(start.operation_id.clone()),
//!     at: 3,
//!     ..start
//! };
//! history.commit(Batch {
//!     id: "two".into(),
//!     parent: 1,
//!     horizon: 12,
//!     changes: vec![moved],
//! })?;
//! assert_eq!(history.query(Entity::B, 4, Some(1))?.deadline, Some(6));
//! assert_eq!(history.query(Entity::B, 4, None)?.deadline, Some(8));
//! assert_eq!(history.intervals(Entity::C, None)?, [(8, None)]);
//! assert!(history.work(None)?["D"].skipped);
//! assert!(history.verify_full(None)?);
//! # Ok(())
//! # }
//! ```

mod evaluator;
mod expression;
mod journal;
mod model;
mod replay;
mod runtime;
mod schedule;

pub use evaluator::{Entity, Observation, Time};
pub use journal::Update;
pub use model::Model;
pub use replay::{Timing, Work};
pub use runtime::{Batch, Change, History};
