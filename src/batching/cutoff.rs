use std::sync::mpsc::{Receiver, Sender};

/// Lifecycle state of a write cutoff point.
///
/// A cutoff starts as [`CutoffState::Waiting`]. The commit worker moves it to
/// [`CutoffState::Completed`] once every transaction accepted at the cutoff
/// boundary has been synchronized and published, or to [`CutoffState::Failed`]
/// when the writer hits a fatal storage error.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CutoffState {
    Waiting,
    Completed,
    Failed,
}

impl CutoffState {
    /// Stable wire spelling used by the control protocol and STATUS.
    pub fn name(self) -> &'static str {
        match self {
            Self::Waiting => "waiting",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }

    pub fn from_wire(value: &str) -> Option<Self> {
        match value {
            "waiting" => Some(Self::Waiting),
            "completed" => Some(Self::Completed),
            "failed" => Some(Self::Failed),
            _ => None,
        }
    }
}

/// Immutable, cloneable view of a cutoff point for protocol replies and tests.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CutoffReceipt {
    /// Monotonic cutoff identifier, starting at 1.
    pub id: u64,
    pub state: CutoffState,
    /// Number of distinct accepted transactions the cutoff still had to wait
    /// for when it was created (0 for an empty/already-durable point).
    pub covered: usize,
    /// Published WAL watermark at completion (or the current watermark while
    /// still waiting). Zero for a failed cutoff before any progress.
    pub watermark: u64,
    /// Group number that carried the final covered transactions.
    pub group: u64,
    /// Fatal storage diagnostic when [`CutoffState::Failed`].
    pub error: Option<String>,
}

impl CutoffReceipt {
    /// The seven tab-separated fields of a `CUTOFF` protocol row, excluding the
    /// leading `CUTOFF` tag.
    pub fn fields(&self) -> [String; 6] {
        [
            self.id.to_string(),
            self.state.name().to_owned(),
            self.watermark.to_string(),
            self.group.to_string(),
            self.covered.to_string(),
            self.error
                .clone()
                .unwrap_or_else(|| "-".to_owned()),
        ]
    }
}

/// Terminal result delivered to a blocking cutoff waiter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum CutoffOutcome {
    Completed(CutoffReceipt),
    Failed(CutoffReceipt),
}

impl CutoffOutcome {
    pub fn receipt(&self) -> &CutoffReceipt {
        match self {
            Self::Completed(receipt) | Self::Failed(receipt) => receipt,
        }
    }

    pub fn is_completed(&self) -> bool {
        matches!(self, Self::Completed(_))
    }
}

/// Result of creating a cutoff through [`crate::batching::Engine::cutoff`].
///
/// Mirrors [`crate::batching::Submission`]: a cutoff that is already at a
/// terminal state is returned [`CutoffSubmission::Known`]; otherwise the caller
/// blocks on the [`CutoffWait`] until the commit worker resolves it.
pub enum CutoffSubmission {
    Known(CutoffOutcome),
    Pending(CutoffWait),
}

/// Blocking handle for a cutoff whose covered transactions are still flushing.
pub struct CutoffWait(pub(super) Receiver<CutoffOutcome>);

impl CutoffWait {
    pub fn wait(self) -> CutoffOutcome {
        self.0.recv().unwrap_or_else(|_| {
            CutoffOutcome::Failed(CutoffReceipt {
                id: 0,
                state: CutoffState::Failed,
                covered: 0,
                watermark: 0,
                group: 0,
                error: Some("cutoff worker disconnected".into()),
            })
        })
    }
}

/// Internal registry record owned by the queue mutex.
#[derive(Debug)]
pub(super) struct Cutoff {
    pub id: u64,
    /// Accept-sequence boundary: every distinct transaction with sequence at or
    /// below this value was accepted before the cutoff was taken.
    pub boundary: u64,
    pub covered: usize,
    pub state: CutoffState,
    pub watermark: u64,
    pub group: u64,
    pub error: Option<String>,
    pub waiters: Vec<Sender<CutoffOutcome>>,
}

impl Cutoff {
    pub fn receipt(&self) -> CutoffReceipt {
        CutoffReceipt {
            id: self.id,
            state: self.state,
            covered: self.covered,
            watermark: self.watermark,
            group: self.group,
            error: self.error.clone(),
        }
    }

    /// Send the terminal outcome to every registered blocking waiter.
    pub fn deliver(&mut self) {
        let outcome = match self.state {
            CutoffState::Completed => CutoffOutcome::Completed(self.receipt()),
            CutoffState::Failed => CutoffOutcome::Failed(self.receipt()),
            CutoffState::Waiting => return,
        };
        for waiter in self.waiters.drain(..) {
            let _ = waiter.send(outcome.clone());
        }
    }
}
