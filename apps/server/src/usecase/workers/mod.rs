//! The server's background work, all jobs of one `tasks::Executor`
//! (assembled by [`executor`], with the market job added in `main.rs`): the index job (per network), the triggers job it queues, the
//! broadcast job those start (designs 066, 084: one per payment, which it
//! owns until mined at a final block or expired), the prune job that
//! clears old succeeded jobs, and the market job that keeps hourly USD
//! candles and values legs by them. Each worker declares its `tasks::Policy`
//! (design 076).

use std::{num::NonZeroU32, sync::Arc, time::Duration};

use base::Container;
use tasks::{Executor, Job, Retry};

use crate::{
    db::Db,
    usecase::{Transport, tasks::Queue},
};

pub(crate) mod broadcast;
pub(crate) mod index;
pub(crate) mod market;
pub(crate) mod prune;
pub(crate) mod trigger;

/// The longest run of every kind but index, until per-method RPC budgets
/// set one per kind; past it the run is dropped and retried.
pub(crate) const TIMEOUT: Duration = Duration::from_secs(60);

/// The retry of a job that must keep recurring (index, prune):
/// attempts never run out, each retry waiting a second longer.
pub(crate) const FOREVER: Retry = Retry {
    attempts: NonZeroU32::MAX,
    backoff: Duration::from_secs(1),
};

/// Builds the core worker executor shared by production and offline tests.
/// The caller may add market feeds before starting it.
#[must_use]
pub(crate) fn executor(
    container: &Arc<Container<Transport>>,
    db: &Db,
    queue: &Queue,
    actions: &Arc<::trigger::actions::Registry<Job>>,
    tick: Duration,
) -> Executor<Queue> {
    Executor::new(queue.clone(), tick)
        .add(index::Index::new(
            container.clone(),
            db.clone(),
            queue.clone(),
        ))
        .add(prune::Prune::new(db.clone(), container.clone()))
        .add(broadcast::Broadcast::new(container.clone(), db.clone()))
        .add(trigger::Round::new(
            container.clone(),
            db.clone(),
            queue.clone(),
            actions.clone(),
        ))
}
