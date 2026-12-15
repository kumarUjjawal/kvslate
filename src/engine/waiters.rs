use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use super::{Job, Request};
use crate::resp::Reply;
use crate::storage::RootChanges;

const MAX_WAITERS: usize = 32;
const MAX_WAIT_BYTES: usize = 8 * 1024 * 1024;
pub(super) const CHECK_INTERVAL: Duration = Duration::from_millis(20);

#[derive(Default)]
pub(super) struct Waiters {
    entries: BTreeMap<u64, Parked>,
    next_ticket: u64,
    bytes: usize,
}

struct Parked {
    request: Request,
    epoch: u64,
    ready_at: Option<u64>,
}

impl Waiters {
    pub(super) fn park(&mut self, mut request: Request, epoch: u64) {
        if request.response.is_closed() {
            return;
        }
        if self.entries.len() == MAX_WAITERS || self.bytes + request.size > MAX_WAIT_BYTES {
            let _ = request
                .response
                .send(Reply::error("TRYAGAIN Kvslate waiter limit"));
            return;
        }
        let Job::Wait { ticket, .. } = &mut request.command else {
            unreachable!();
        };
        let id = *ticket.get_or_insert_with(|| {
            self.next_ticket += 1;
            self.next_ticket
        });
        // Only the waiter budget accounts for this request until it completes.
        request.permits = None;
        self.bytes += request.size;
        self.entries.insert(
            id,
            Parked {
                request,
                epoch,
                ready_at: None,
            },
        );
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn mark_ready(&mut self, changes: &RootChanges, topology: bool, sequence: u64) {
        if changes.is_empty() && !topology {
            return;
        }
        for entry in self.entries.values_mut() {
            let Job::Wait { command, .. } = &entry.request.command else {
                unreachable!();
            };
            if topology
                || command
                    .keys
                    .iter()
                    .any(|key| changes.contains_key(&(entry.epoch, key.clone())))
            {
                entry.ready_at = Some(sequence);
            }
        }
    }

    pub(super) fn next_ready(&self) -> Option<(u64, u64)> {
        self.entries
            .iter()
            .find_map(|(&id, entry)| Some((id, entry.ready_at?)))
    }

    pub(super) fn take(&mut self, id: u64) -> Option<Request> {
        let entry = self.entries.remove(&id)?;
        self.bytes -= entry.request.size;
        Some(entry.request)
    }

    pub(super) fn clean_up(&mut self, now: Instant) {
        let expired: Vec<_> = self
            .entries
            .iter()
            .filter_map(|(&id, entry)| {
                let request = &entry.request;
                let Job::Wait { deadline, .. } = &request.command else {
                    unreachable!();
                };
                (request.response.is_closed() || deadline.is_some_and(|at| at <= now)).then_some(id)
            })
            .collect();
        for id in expired {
            self.complete(id, false);
        }
    }

    pub(super) fn unblock(&mut self, client_id: i64, as_error: bool) -> bool {
        let id = self.entries.iter().find_map(|(&id, entry)| {
            let Job::Wait { client, .. } = &entry.request.command else {
                unreachable!();
            };
            (*client == client_id).then_some(id)
        });
        id.is_some_and(|id| self.complete(id, as_error))
    }

    fn complete(&mut self, id: u64, as_error: bool) -> bool {
        let Some(request) = self.take(id) else {
            return false;
        };
        let Job::Wait { command, .. } = request.command else {
            unreachable!();
        };
        let reply = if as_error {
            Reply::error("UNBLOCKED client unblocked via CLIENT UNBLOCK")
        } else {
            command.timeout_reply()
        };
        request.response.send(reply).is_ok()
    }
}
