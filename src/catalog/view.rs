use std::collections::BTreeMap;
use std::ops::Bound;
use std::sync::Arc;

use crate::model::{Group, Operation, MAX_KEY_BYTES};

const SHARD_COUNT: usize = 16;
pub const MAX_PAGE_ITEMS: usize = 32;

type Shard = BTreeMap<Arc<[u8]>, Value>;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Value {
    pub bytes: Arc<[u8]>,
    pub sequence: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Entry {
    pub key: Arc<[u8]>,
    pub value: Value,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page {
    pub entries: Vec<Entry>,
    pub after: Option<Arc<[u8]>>,
    pub watermark: u64,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Range {
    lower: Option<Vec<u8>>,
    upper: Option<Vec<u8>>,
    after: Option<Vec<u8>>,
    limit: usize,
}

impl Range {
    pub fn new(
        lower: Option<Vec<u8>>,
        upper: Option<Vec<u8>>,
        after: Option<Vec<u8>>,
        limit: usize,
    ) -> Result<Self, String> {
        for bound in [&lower, &upper, &after].into_iter().flatten() {
            if bound.is_empty() || bound.len() > MAX_KEY_BYTES {
                return Err(format!("range keys must contain 1–{MAX_KEY_BYTES} bytes"));
            }
        }
        if let (Some(lower), Some(upper)) = (&lower, &upper) {
            if lower >= upper {
                return Err("range start must precede its exclusive end".into());
            }
        }
        if !(1..=MAX_PAGE_ITEMS).contains(&limit) {
            return Err(format!("page limit must be 1–{MAX_PAGE_ITEMS}"));
        }
        Ok(Self {
            lower,
            upper,
            after,
            limit,
        })
    }

    fn start(&self) -> Bound<&[u8]> {
        match (self.lower.as_deref(), self.after.as_deref()) {
            (Some(lower), Some(after)) if lower > after => Bound::Included(lower),
            (_, Some(after)) => Bound::Excluded(after),
            (Some(lower), None) => Bound::Included(lower),
            (None, None) => Bound::Unbounded,
        }
    }

    fn end(&self) -> Bound<&[u8]> {
        match self.upper.as_deref() {
            Some(upper) => Bound::Excluded(upper),
            None => Bound::Unbounded,
        }
    }
}

#[derive(Clone, Debug)]
pub struct View {
    shards: [Arc<Shard>; SHARD_COUNT],
    group: u64,
    watermark: u64,
    count: usize,
}

impl View {
    pub(super) fn empty() -> Self {
        Self {
            shards: std::array::from_fn(|_| Arc::new(BTreeMap::new())),
            group: 0,
            watermark: 0,
            count: 0,
        }
    }

    pub(super) fn apply(&self, group: &Group) -> Self {
        let mut next = self.clone();
        for entry in group.entries() {
            for operation in entry.proposal.operations() {
                let shard = Arc::make_mut(&mut next.shards[shard_number(operation.key())]);
                match operation {
                    Operation::Put { key, value } => {
                        let new = Value {
                            bytes: Arc::from(value.as_slice()),
                            sequence: entry.sequence,
                        };
                        if let Some(previous) = shard.get_mut(key.as_slice()) {
                            *previous = new;
                        } else {
                            shard.insert(Arc::from(key.as_slice()), new);
                            next.count += 1;
                        }
                    }
                    Operation::Delete { key } => {
                        if shard.remove(key.as_slice()).is_some() {
                            next.count -= 1;
                        }
                    }
                }
            }
        }
        next.group = group.number();
        next.watermark = group.watermark();
        next
    }

    pub fn group(&self) -> u64 {
        self.group
    }

    pub fn watermark(&self) -> u64 {
        self.watermark
    }

    pub fn len(&self) -> usize {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    pub fn get(&self, key: &[u8]) -> Option<&Value> {
        self.shards[shard_number(key)].get(key)
    }

    pub fn page(&self, range: &Range) -> Page {
        let mut page = Page {
            entries: Vec::with_capacity(range.limit),
            after: None,
            watermark: self.watermark,
        };
        let start = range.start();
        let end = range.end();
        let first_shard = match start {
            Bound::Unbounded => 0,
            Bound::Included(key) | Bound::Excluded(key) => shard_number(key),
        };
        let last_shard = match end {
            Bound::Unbounded => SHARD_COUNT - 1,
            Bound::Excluded(upper) => {
                if bound_key(start).is_some_and(|lower| lower >= upper) {
                    return page;
                }
                shard_number(upper)
            }
            Bound::Included(_) => unreachable!("range upper bound is exclusive"),
        };

        for shard in &self.shards[first_shard..=last_shard] {
            for (key, value) in shard.range::<[u8], _>((start, end)) {
                if page.entries.len() == range.limit {
                    page.after = page.entries.last().map(|entry| Arc::clone(&entry.key));
                    return page;
                }
                page.entries.push(Entry {
                    key: Arc::clone(key),
                    value: value.clone(),
                });
            }
        }
        page
    }
}

fn shard_number(key: &[u8]) -> usize {
    key.first().map_or(0, |byte| usize::from(byte >> 4))
}

fn bound_key(bound: Bound<&[u8]>) -> Option<&[u8]> {
    match bound {
        Bound::Included(key) | Bound::Excluded(key) => Some(key),
        Bound::Unbounded => None,
    }
}
