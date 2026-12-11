use std::sync::{Condvar, Mutex};
use std::time::Duration;

use crate::model::MAX_GROUP_BYTES;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fault {
    BeforeWrite,
    Split { byte: usize },
    BeforeSync,
    AfterSync,
    FailWrite,
    FailSync,
}

/// A fault that makes the active group fail immediately instead of pausing.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FailPoint {
    Write,
    Sync,
}

impl Fault {
    pub fn name(self) -> &'static str {
        match self {
            Self::BeforeWrite => "before_write",
            Self::Split { .. } => "partial",
            Self::BeforeSync => "before_sync",
            Self::AfterSync => "after_sync",
            Self::FailWrite => "fail_write",
            Self::FailSync => "fail_sync",
        }
    }

    pub fn cut(self) -> Option<usize> {
        match self {
            Self::Split { byte } => Some(byte),
            _ => None,
        }
    }

    pub fn fail_point(self) -> Option<FailPoint> {
        match self {
            Self::FailWrite => Some(FailPoint::Write),
            Self::FailSync => Some(FailPoint::Sync),
            _ => None,
        }
    }

    pub fn is_failure(self) -> bool {
        self.fail_point().is_some()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Gate {
    pub fault: Fault,
    pub hold: Duration,
    pub generation: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Marker {
    pub gate: Gate,
    pub group: u64,
    pub offset: u64,
    pub paused: bool,
}

#[derive(Default)]
struct State {
    generation: u64,
    armed: Option<Gate>,
    active: Option<Marker>,
}

pub struct Faults {
    enabled: bool,
    state: Mutex<State>,
    changed: Condvar,
}

impl Faults {
    pub fn new(enabled: bool) -> Self {
        Self {
            enabled,
            state: Mutex::new(State::default()),
            changed: Condvar::new(),
        }
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn arm(&self, fault: Fault, hold: Duration) -> Result<Gate, String> {
        if !self.enabled {
            return Err("fault controls require an explicitly enabled synthetic service".into());
        }
        if fault.is_failure() {
            if hold > Duration::from_secs(60) {
                return Err("fault hold must be at most 60000 ms".into());
            }
        } else if hold.is_zero() || hold > Duration::from_secs(60) {
            return Err("fault hold must be between 1 and 60000 ms".into());
        }
        if fault
            .cut()
            .is_some_and(|byte| !(1..MAX_GROUP_BYTES).contains(&byte))
        {
            return Err(format!(
                "partial write point must be 1..{}",
                MAX_GROUP_BYTES - 1
            ));
        }
        let mut state = self.state.lock().expect("fault lock");
        if state.armed.is_some() || state.active.is_some() {
            return Err("a fault gate already exists".into());
        }
        state.generation = state
            .generation
            .checked_add(1)
            .ok_or("fault generation space exhausted")?;
        let gate = Gate {
            fault,
            hold,
            generation: state.generation,
        };
        state.armed = Some(gate);
        Ok(gate)
    }

    pub fn consume(&self, group: u64) -> Option<Gate> {
        let mut state = self.state.lock().expect("fault lock");
        let gate = state.armed.take()?;
        state.active = Some(Marker {
            gate,
            group,
            offset: 0,
            paused: false,
        });
        Some(gate)
    }

    pub fn pause(&self, gate: Gate, offset: u64) {
        let mut state = self.state.lock().expect("fault lock");
        let Some(marker) = state.active.as_mut() else {
            return;
        };
        if marker.gate != gate {
            return;
        }
        marker.offset = offset;
        marker.paused = true;
        let (mut state, _) = self
            .changed
            .wait_timeout_while(state, gate.hold, |current| {
                current.active.is_some_and(|marker| marker.gate == gate)
            })
            .expect("fault wait");
        if state.active.is_some_and(|marker| marker.gate == gate) {
            state.active = None;
        }
    }

    pub fn finish(&self, gate: Gate) {
        let mut state = self.state.lock().expect("fault lock");
        if state.active.is_some_and(|marker| marker.gate == gate) {
            state.active = None;
        }
    }

    pub fn release(&self, generation: u64) -> Result<(), String> {
        let mut state = self.state.lock().expect("fault lock");
        if state
            .armed
            .is_some_and(|gate| gate.generation == generation)
        {
            state.armed = None;
        } else if state
            .active
            .is_some_and(|marker| marker.gate.generation == generation)
        {
            state.active = None;
            self.changed.notify_all();
        } else {
            return Err(format!("no active fault gate with generation {generation}"));
        }
        Ok(())
    }

    pub fn observed(&self) -> (Option<Gate>, Option<Marker>) {
        let state = self.state.lock().expect("fault lock");
        (state.armed, state.active)
    }

    /// Drop any gate left behind by a failed group so a reopened writer starts clean.
    pub fn reset(&self) {
        let mut state = self.state.lock().expect("fault lock");
        state.armed = None;
        state.active = None;
    }
}
