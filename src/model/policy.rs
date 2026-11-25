use std::time::Duration;

use super::{Tier, MAX_GROUP_BYTES, MAX_GROUP_ITEMS, MIN_GROUP_BYTES};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Revision {
    pub generation: u64,
    pub policy: Policy,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Policy {
    pub ordinary_wait_ms: u64,
    pub rush_wait_ms: u64,
    pub group_items: usize,
    pub group_bytes: usize,
}

impl Default for Policy {
    fn default() -> Self {
        Self {
            ordinary_wait_ms: 28,
            rush_wait_ms: 2,
            group_items: 16,
            group_bytes: 256 * 1024,
        }
    }
}

impl Policy {
    pub fn validate(self) -> Result<Self, String> {
        if self.ordinary_wait_ms > 5_000 {
            return Err("ordinary waiting window may not exceed 5000 ms".into());
        }
        if self.rush_wait_ms > self.ordinary_wait_ms {
            return Err("rush waiting window may not exceed ordinary waiting window".into());
        }
        if !(1..=MAX_GROUP_ITEMS).contains(&self.group_items) {
            return Err(format!("group item limit must be 1..={MAX_GROUP_ITEMS}"));
        }
        if !(MIN_GROUP_BYTES..=MAX_GROUP_BYTES).contains(&self.group_bytes) {
            return Err(format!(
                "group byte limit must be {MIN_GROUP_BYTES}..={MAX_GROUP_BYTES}"
            ));
        }
        Ok(self)
    }

    pub fn wait_for(self, tier: Tier) -> Duration {
        let milliseconds = match tier {
            Tier::Ordinary => self.ordinary_wait_ms,
            Tier::Rush => self.rush_wait_ms,
        };
        Duration::from_millis(milliseconds)
    }
}
