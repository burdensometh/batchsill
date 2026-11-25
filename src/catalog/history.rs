use std::ops::Deref;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use super::View;

pub struct PinPool {
    limit: usize,
    occupied: AtomicUsize,
}

impl PinPool {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            occupied: AtomicUsize::new(0),
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    pub fn occupied(&self) -> usize {
        self.occupied.load(Ordering::Acquire)
    }

    pub fn acquire(self: &Arc<Self>, capture: impl FnOnce() -> Arc<View>) -> Result<Pin, String> {
        self.occupied
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < self.limit).then_some(count + 1)
            })
            .map_err(|_| "all reader snapshot slots are occupied")?;
        Ok(Pin {
            view: capture(),
            pool: Arc::clone(self),
        })
    }
}

pub struct Pin {
    view: Arc<View>,
    pool: Arc<PinPool>,
}

impl Pin {
    pub fn snapshot(&self) -> Arc<View> {
        Arc::clone(&self.view)
    }
}

impl Deref for Pin {
    type Target = View;

    fn deref(&self) -> &View {
        &self.view
    }
}

impl Drop for Pin {
    fn drop(&mut self) {
        self.pool.occupied.fetch_sub(1, Ordering::AcqRel);
    }
}
