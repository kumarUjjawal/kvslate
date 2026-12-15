use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use tokio::sync::oneshot;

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
    observed_at: u64,
}

impl Waiters {
    pub(super) fn has_capacity(&self, size: usize) -> bool {
        self.entries.len() < MAX_WAITERS && self.bytes + size <= MAX_WAIT_BYTES
    }

    pub(super) fn park(&mut self, mut request: Request, epoch: u64, observed_at: u64) {
        if request.response.is_closed() {
            return;
        }
        debug_assert!(self.has_capacity(request.size));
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
                observed_at,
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

    pub(super) fn clean_up(&mut self, now: Instant, durable: u64) {
        let expired: Vec<_> = self
            .entries
            .iter_mut()
            .filter_map(|(&id, entry)| {
                let request = &entry.request;
                let Job::Wait { deadline, .. } = &request.command else {
                    unreachable!();
                };
                if request.response.is_closed() {
                    return Some(id);
                }
                if deadline.is_some_and(|at| at <= now) {
                    // Once timeout wins, no readiness event may revive this waiter.
                    entry.ready_at = None;
                    if durable >= entry.observed_at {
                        return Some(id);
                    }
                }
                None
            })
            .collect();
        for id in expired {
            if let Some(request) = self.take(id) {
                let Job::Wait { command, .. } = request.command else {
                    unreachable!();
                };
                let _ = request.response.send(command.timeout_reply());
            }
        }
    }

    pub(super) fn unblock(
        &mut self,
        client_id: i64,
        as_error: bool,
    ) -> Option<(oneshot::Sender<Reply>, Reply, u64)> {
        let now = Instant::now();
        let (&id, waiter) = self.entries.iter().find(|(_, entry)| {
            let Job::Wait {
                client, deadline, ..
            } = &entry.request.command
            else {
                unreachable!();
            };
            *client == client_id
                && !entry.request.response.is_closed()
                && deadline.is_none_or(|at| at > now)
        })?;
        let sequence = waiter.observed_at;
        let request = self.take(id)?;
        let Job::Wait { command, .. } = request.command else {
            unreachable!();
        };
        let reply = if as_error {
            Reply::error("UNBLOCKED client unblocked via CLIENT UNBLOCK")
        } else {
            command.timeout_reply()
        };
        Some((request.response, reply, sequence))
    }
}
