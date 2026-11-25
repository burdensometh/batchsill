mod history;
mod view;

use std::collections::HashMap;
use std::sync::{Arc, RwLock};

use crate::model::{Group, Proposal, Receipt, Ticket};

pub use history::{Pin, PinPool};
pub use view::{Entry, Page, Range, Value, View, MAX_PAGE_ITEMS};

struct Published {
    view: Arc<View>,
    tickets: HashMap<Ticket, Record>,
}

#[derive(Clone, Debug)]
pub struct Record {
    pub receipt: Receipt,
    original: Arc<Proposal>,
}

impl Record {
    pub fn same_mutations(&self, candidate: &Proposal) -> bool {
        self.original.same_mutations(candidate)
    }
}

pub struct Catalog {
    published: RwLock<Published>,
    pins: Arc<PinPool>,
}

impl Catalog {
    pub fn new(pin_limit: usize) -> Self {
        Self {
            published: RwLock::new(Published {
                view: Arc::new(View::empty()),
                tickets: HashMap::new(),
            }),
            pins: Arc::new(PinPool::new(pin_limit)),
        }
    }

    pub fn view(&self) -> Arc<View> {
        Arc::clone(&self.published.read().expect("catalog lock").view)
    }

    pub fn pin(&self) -> Result<Pin, String> {
        self.pins.acquire(|| self.view())
    }

    pub fn active_pins(&self) -> usize {
        self.pins.occupied()
    }

    pub fn pin_limit(&self) -> usize {
        self.pins.limit()
    }

    pub fn record(&self, ticket: &Ticket) -> Option<Record> {
        self.published
            .read()
            .expect("catalog lock")
            .tickets
            .get(ticket)
            .cloned()
    }

    pub fn size(&self) -> CatalogSize {
        let published = self.published.read().expect("catalog lock");
        CatalogSize {
            keys: published.view.len(),
            tickets: published.tickets.len(),
            group: published.view.group(),
            watermark: published.view.watermark(),
        }
    }

    pub fn publish(&self, group: &Group) -> Result<(), String> {
        let mut published = self.published.write().expect("catalog lock");
        if published.view.group().checked_add(1) != Some(group.number())
            || published.view.watermark().checked_add(1) != Some(group.first())
        {
            return Err("catalog publication would introduce a sequence gap".into());
        }
        for entry in group.entries() {
            if published.tickets.contains_key(entry.proposal.ticket()) {
                return Err(format!(
                    "committed ticket {} appears twice",
                    entry.proposal.ticket()
                ));
            }
        }

        let next = published.view.apply(group);
        for entry in group.entries() {
            let record = Record {
                receipt: Receipt::for_entry(group, entry),
                original: Arc::clone(&entry.proposal),
            };
            published
                .tickets
                .insert(record.receipt.ticket.clone(), record);
        }
        published.view = Arc::new(next);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CatalogSize {
    pub keys: usize,
    pub tickets: usize,
    pub group: u64,
    pub watermark: u64,
}
