use std::fmt::Write as _;
use std::net::{IpAddr, SocketAddr};

use serde::{Deserialize, Serialize};

use crate::resp::Reply;

use super::SLOT_COUNT;

const MAX_NODES: usize = 64;
const MAX_RANGES: usize = 1024;
const DESCRIPTION_LIMIT: usize = 64 * 1024;

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Node {
    pub(super) id: String,
    pub(super) endpoint: SocketAddr,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) parent: Option<String>,
}

#[derive(Clone, Deserialize, Eq, PartialEq, Serialize)]
pub(super) struct Topology {
    pub(super) version: i64,
    pub(super) ownership_epoch: i64,
    nodes: Vec<Node>,
    // Index into the sorted list of nodes. Every slot has exactly one owner.
    owners: Vec<u8>,
}

pub(crate) fn valid_id(id: &str) -> bool {
    id.len() == 40
        && id
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn bad_topology() -> Reply {
    Reply::error("ERR invalid cluster topology")
}

impl Topology {
    pub(super) fn parse(description: &[u8], version: i64) -> Result<Self, Reply> {
        if description.len() > DESCRIPTION_LIMIT || version < 0 {
            return Err(bad_topology());
        }
        let description = std::str::from_utf8(description).map_err(|_| bad_topology())?;
        let mut lines = description.lines().filter(|line| !line.trim().is_empty());
        let mut definitions = Vec::new();
        for line in lines.by_ref().take(MAX_NODES) {
            let mut fields = line.split_ascii_whitespace();
            let (Some(id), Some(ip), Some(port), Some(role), Some(parent)) = (
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
                fields.next(),
            ) else {
                return Err(bad_topology());
            };
            let parent = match (role, parent) {
                ("master", "-") => None,
                ("slave" | "replica", id) if valid_id(id) => Some(id.to_owned()),
                _ => return Err(bad_topology()),
            };
            let ip: IpAddr = ip.parse().map_err(|_| bad_topology())?;
            let port = port.parse().map_err(|_| bad_topology())?;
            if !valid_id(id) || ip.is_unspecified() || port == 0 {
                return Err(bad_topology());
            }
            definitions.push((
                Node {
                    id: id.to_owned(),
                    endpoint: SocketAddr::new(ip, port),
                    parent,
                },
                fields,
            ));
        }
        if lines.next().is_some() {
            return Err(bad_topology());
        }
        definitions.sort_unstable_by(|(a, _), (b, _)| a.id.cmp(&b.id));
        let mut owners = vec![u8::MAX; SLOT_COUNT];
        let mut nodes = Vec::with_capacity(definitions.len());
        let mut ranges = 0;
        for (index, (node, fields)) in definitions.into_iter().enumerate() {
            let before = ranges;
            for field in fields {
                ranges += 1;
                if ranges > MAX_RANGES {
                    return Err(bad_topology());
                }
                let (start, end) = field.split_once('-').unwrap_or((field, field));
                let start = start.parse::<usize>().map_err(|_| bad_topology())?;
                let end = end.parse::<usize>().map_err(|_| bad_topology())?;
                let span = owners
                    .get_mut(start..=end)
                    .filter(|span| !span.is_empty())
                    .ok_or_else(bad_topology)?;
                if span.iter().any(|owner| *owner != u8::MAX) {
                    return Err(bad_topology());
                }
                span.fill(index as u8);
            }
            if (ranges == before) != node.parent.is_some() {
                return Err(bad_topology());
            }
            nodes.push(node);
        }
        let result = Self {
            version,
            ownership_epoch: version,
            nodes,
            owners,
        };
        if !result.valid() {
            return Err(bad_topology());
        }
        Ok(result)
    }

    pub(super) fn valid(&self) -> bool {
        (0..=self.version).contains(&self.ownership_epoch)
            && (1..=MAX_NODES).contains(&self.nodes.len())
            && self.owners.len() == SLOT_COUNT
            && self
                .owners
                .iter()
                .all(|index| (*index as usize) < self.nodes.len())
            && self.nodes.windows(2).all(|pair| pair[0].id < pair[1].id)
            && self.nodes.iter().enumerate().all(|(index, node)| {
                valid_id(&node.id)
                    && !node.endpoint.ip().is_unspecified()
                    && node.endpoint.port() != 0
                    && self.nodes[..index]
                        .iter()
                        .all(|other| other.endpoint != node.endpoint)
                    && match &node.parent {
                        None => self.owners.contains(&(index as u8)),
                        Some(parent) => {
                            !self.owners.contains(&(index as u8))
                                && self
                                    .node(parent)
                                    .is_some_and(|owner| owner.parent.is_none())
                        }
                    }
            })
            && self.ranges().count() <= MAX_RANGES
    }

    pub(super) fn node(&self, id: &str) -> Option<&Node> {
        self.nodes.iter().find(|node| node.id == id)
    }

    pub(super) fn primary_ids(&self) -> impl Iterator<Item = &str> {
        self.nodes
            .iter()
            .filter(|node| node.parent.is_none())
            .map(|node| node.id.as_str())
    }

    pub(super) fn endpoint_in_use(&self, endpoint: SocketAddr, except: &str) -> bool {
        self.nodes
            .iter()
            .any(|node| node.endpoint == endpoint && node.id != except)
    }

    pub(super) fn set_endpoint(&mut self, id: &str, endpoint: SocketAddr, version: i64) {
        let node = self
            .nodes
            .iter_mut()
            .find(|node| node.id == id)
            .expect("configured shard");
        node.endpoint = endpoint;
        self.version = version;
    }

    pub(super) fn compatible_update(&self, other: &Self, local: &str) -> bool {
        self.nodes
            .iter()
            .all(|node| other.node(&node.id) == Some(node))
            && other
                .nodes
                .iter()
                .all(|node| node.parent.is_some() || self.node(&node.id).is_some())
            && self.owners.iter().zip(&other.owners).all(|(&old, &new)| {
                let old = self.nodes[old as usize].id.as_str();
                let new = other.nodes[new as usize].id.as_str();
                old == new || old != local && new != local
            })
    }

    pub(super) fn can_transfer(&self, slot: u16, target: &str) -> bool {
        let current = self.owners[slot as usize];
        self.nodes[current as usize].id != target
            && self.node(target).is_some_and(|node| node.parent.is_none())
            && self
                .owners
                .iter()
                .filter(|owner| **owner == current)
                .take(2)
                .count()
                == 2
    }

    pub(super) fn transfer(
        &mut self,
        slot: u16,
        target: &str,
        version: i64,
    ) -> Result<(), crate::storage::StorageError> {
        use crate::storage::StorageError;
        if self.version.checked_add(1) != Some(version) || !self.can_transfer(slot, target) {
            return Err(StorageError::Format);
        }
        let index = self
            .nodes
            .iter()
            .position(|node| node.id == target)
            .ok_or(StorageError::Format)?;
        self.owners[slot as usize] = index as u8;
        if self.ranges().count() > MAX_RANGES {
            return Err(StorageError::Format);
        }
        self.version = version;
        self.ownership_epoch = version;
        Ok(())
    }

    pub(super) fn same_assignment(&self, other: &Self) -> bool {
        // Existing endpoints cannot change roles during a rolling update.
        self.nodes
            .iter()
            .all(|node| other.node(&node.id) == Some(node))
            && self
                .owners
                .iter()
                .zip(&other.owners)
                .all(|(&old, &new)| self.nodes[old as usize].id == other.nodes[new as usize].id)
    }

    fn replicas(&self, primary: &Node) -> impl Iterator<Item = &Node> {
        self.nodes
            .iter()
            .filter(move |node| node.parent.as_ref() == Some(&primary.id))
    }

    pub(super) fn owner(&self, slot: u16) -> &Node {
        &self.nodes[self.owners[slot as usize] as usize]
    }

    fn ranges(&self) -> impl Iterator<Item = (usize, usize, u8)> + '_ {
        let mut start = 0;
        std::iter::from_fn(move || {
            let index = *self.owners.get(start)?;
            let first = start;
            start += self.owners[start..]
                .iter()
                .take_while(|owner| **owner == index)
                .count();
            Some((first, start - 1, index))
        })
    }

    pub(super) fn slots(&self) -> Reply {
        Reply::Array(
            self.ranges()
                .map(|(first, last, owner)| {
                    let primary = &self.nodes[owner as usize];
                    let mut range = vec![Reply::Integer(first as i64), Reply::Integer(last as i64)];
                    range.extend(std::iter::once(primary).chain(self.replicas(primary)).map(
                        |node| {
                            Reply::Array(vec![
                                Reply::bulk(node.endpoint.ip().to_string()),
                                Reply::Integer(i64::from(node.endpoint.port())),
                                Reply::bulk(node.id.clone()),
                                Reply::Map(vec![]),
                            ])
                        },
                    ));
                    Reply::Array(range)
                })
                .collect(),
        )
    }

    pub(super) fn shards(&self, local: Option<&str>, replica: Option<(i64, bool)>) -> Reply {
        let mut slots = (0..self.nodes.len())
            .map(|_| Vec::new())
            .collect::<Vec<_>>();
        for (first, last, owner) in self.ranges() {
            slots[owner as usize]
                .extend([Reply::Integer(first as i64), Reply::Integer(last as i64)]);
        }
        Reply::Array(
            self.nodes
                .iter()
                .zip(slots)
                .filter(|(node, _)| node.parent.is_none())
                .map(|(primary, slots)| {
                    let nodes = std::iter::once(primary)
                        .chain(self.replicas(primary))
                        .map(|node| {
                            let ip = node.endpoint.ip().to_string();
                            let (offset, loading) = replica
                                .filter(|_| local == Some(node.id.as_str()))
                                .unwrap_or((0, false));
                            Reply::Map(vec![
                                (Reply::bulk("id"), Reply::bulk(node.id.clone())),
                                (
                                    Reply::bulk("port"),
                                    Reply::Integer(i64::from(node.endpoint.port())),
                                ),
                                (Reply::bulk("ip"), Reply::bulk(ip.clone())),
                                (Reply::bulk("endpoint"), Reply::bulk(ip)),
                                (
                                    Reply::bulk("role"),
                                    Reply::bulk(if node.parent.is_some() {
                                        "replica"
                                    } else {
                                        "master"
                                    }),
                                ),
                                (Reply::bulk("replication-offset"), Reply::Integer(offset)),
                                (
                                    Reply::bulk("health"),
                                    Reply::bulk(if loading { "loading" } else { "online" }),
                                ),
                            ])
                        })
                        .collect();
                    Reply::Map(vec![
                        (Reply::bulk("slots"), Reply::Array(slots)),
                        (Reply::bulk("nodes"), Reply::Array(nodes)),
                    ])
                })
                .collect(),
        )
    }

    pub(super) fn nodes(&self, local: Option<&str>) -> Reply {
        let mut lines = (0..self.nodes.len())
            .map(|_| String::new())
            .collect::<Vec<_>>();
        for (node, line) in self.nodes.iter().zip(&mut lines) {
            let myself = if local == Some(node.id.as_str()) {
                "myself,"
            } else {
                ""
            };
            let role = if node.parent.is_some() {
                "slave"
            } else {
                "master"
            };
            let parent = node.parent.as_deref().unwrap_or("-");
            write!(
                line,
                "{} {}@0 {myself}{role} {parent} 0 0 {} connected",
                node.id, node.endpoint, self.ownership_epoch
            )
            .unwrap();
        }
        for (first, last, owner) in self.ranges() {
            let line = &mut lines[owner as usize];
            if first == last {
                write!(line, " {first}").unwrap();
            } else {
                write!(line, " {first}-{last}").unwrap();
            }
        }
        for line in &mut lines {
            line.push('\n');
        }
        Reply::Text(lines.concat().into())
    }
}

pub(super) fn info(topology: Option<&Topology>) -> Reply {
    let state = if topology.is_some() { "ok" } else { "fail" };
    let slots = topology.map_or(0, |_| SLOT_COUNT);
    let masters = topology.map_or(0, |value| {
        value
            .nodes
            .iter()
            .filter(|node| node.parent.is_none())
            .count()
    });
    let known = topology.map_or(1, |value| value.nodes.len());
    let epoch = topology.map_or(0, |value| value.version);
    let mine = topology.map_or(0, |value| value.ownership_epoch);
    Reply::Text(format!(
        "cluster_state:{state}\r\ncluster_slots_assigned:{slots}\r\ncluster_slots_ok:{slots}\r\n\
         cluster_slots_pfail:0\r\ncluster_slots_fail:0\r\ncluster_known_nodes:{known}\r\n\
         cluster_size:{masters}\r\ncluster_current_epoch:{epoch}\r\ncluster_my_epoch:{mine}\r\n\
         cluster_stats_messages_sent:0\r\ncluster_stats_messages_received:0\r\n\
         total_cluster_links_buffer_limit_exceeded:0\r\n"
    ).into())
}
