//! The order of sending. Nothing here touches the disk.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use crate::{
    Act, InputError, JobDir, LayerId, LeftLayer, MAX_POINT_BYTES, MAX_POINTS, NewPoint, PointName,
    PointOrder, SandboxId, Step, UnsentDrop, UnsentLayer, UnsentPoint, VolumeInput,
};

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(crate) struct Job {
    pub(crate) queue: Vec<Entry>,
    pub(crate) wait: Wait,
    /// The highest order a queued name or a removal has had.
    pub(crate) highest: Option<PointOrder>,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Wait {
    pub(crate) tries: u64,
    pub(crate) not_before_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Entry {
    Layer(LayerEntry),
    Point(PointEntry),
    Drop(DropEntry),
    /// A name forgotten before it was sent, kept until the caller says it has
    /// seen it. Nothing is sent for it.
    Dropped(DroppedEntry),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LayerEntry {
    pub(crate) id: LayerId,
    pub(crate) row: Row,
    pub(crate) stored: bool,
    pub(crate) since_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum Row {
    Unsent,
    In,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct PointEntry {
    pub(crate) sandbox: SandboxId,
    pub(crate) name: PointName,
    pub(crate) order: PointOrder,
    pub(crate) layer: Option<LayerId>,
    /// The layer has been in the input since the name was queued, so the name
    /// goes when the layer does.
    pub(crate) own: bool,
}

/// The record of a forgotten name. It is never longer than the entry of the
/// name was, so forgetting a name cannot pass the limits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DroppedEntry {
    pub(crate) sandbox: SandboxId,
    pub(crate) name: PointName,
    pub(crate) order: PointOrder,
    pub(crate) layer: Option<LayerId>,
}

/// An owed removal of a name. No layer's loss and no later name removes it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DropEntry {
    pub(crate) sandbox: SandboxId,
    pub(crate) name: PointName,
    pub(crate) order: PointOrder,
}

#[derive(Debug, Default)]
pub(crate) struct Synced {
    pub(crate) added: HashSet<LayerId>,
    pub(crate) dropped_layers: Vec<LayerId>,
    pub(crate) dropped_points: Vec<UnsentPoint>,
}

impl Synced {
    pub(crate) fn changed(&self) -> bool {
        !self.added.is_empty() || !self.dropped_layers.is_empty() || !self.dropped_points.is_empty()
    }
}

/// Why a name was not queued.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Refused {
    Full,
    NotNewest(LayerId),
    Changed(PointName),
    Removed(PointName),
    NotKnown(PointName),
}

/// The waiting names, removals and records would pass their limits.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Full;

/// Brings the queue in line with the layers the caller has now.
pub(crate) fn sync(
    queue: &mut Vec<Entry>,
    input: &VolumeInput<'_>,
    now_ms: u64,
) -> Result<Synced, InputError> {
    let present: HashSet<LayerId> = input.layers.iter().map(|layer| layer.id).collect();
    let mut synced = Synced::default();
    let mut known = HashSet::new();
    queue.retain_mut(|entry| match entry {
        Entry::Layer(layer) if present.contains(&layer.id) => {
            known.insert(layer.id);
            true
        }
        Entry::Layer(layer) => {
            synced.dropped_layers.push(layer.id);
            false
        }
        Entry::Point(point) => {
            let listed = point.layer.map(|id| present.contains(&id));
            // Also a name that was queued before its layer was listed. The
            // layer is new to the file then, so this call writes the mark.
            point.own |= listed == Some(true);
            let gone = point.own && listed == Some(false);
            if gone {
                synced.dropped_points.push(unsent_point(point));
            }
            !gone
        }
        Entry::Drop(_) | Entry::Dropped(_) => true,
    });
    keep_record(queue, &synced.dropped_points);
    for layer in input.layers {
        if !known.contains(&layer.id) {
            synced.added.insert(layer.id);
            queue.push(Entry::Layer(LayerEntry {
                id: layer.id,
                row: Row::Unsent,
                stored: false,
                since_ms: now_ms,
            }));
        }
    }
    let queued = layers(queue).map(|layer| layer.id);
    if !queued.eq(input.layers.iter().map(|layer| layer.id)) {
        return Err(InputError::Order);
    }
    Ok(synced)
}

fn layers(queue: &[Entry]) -> impl Iterator<Item = &LayerEntry> {
    queue.iter().filter_map(|entry| match entry {
        Entry::Layer(layer) => Some(layer),
        Entry::Point(_) | Entry::Drop(_) | Entry::Dropped(_) => None,
    })
}

fn points(queue: &[Entry]) -> impl Iterator<Item = &PointEntry> {
    queue.iter().filter_map(|entry| match entry {
        Entry::Point(point) => Some(point),
        Entry::Layer(_) | Entry::Drop(_) | Entry::Dropped(_) => None,
    })
}

fn unsent_point(point: &PointEntry) -> UnsentPoint {
    UnsentPoint {
        sandbox: point.sandbox,
        name: point.name.clone(),
        order: point.order,
        layer: point.layer,
    }
}

fn drops(queue: &[Entry]) -> impl Iterator<Item = &DropEntry> {
    queue.iter().filter_map(|entry| match entry {
        Entry::Drop(drop) => Some(drop),
        Entry::Layer(_) | Entry::Point(_) | Entry::Dropped(_) => None,
    })
}

/// The forgotten names still on record, in the order they were forgotten.
pub(crate) fn dropped(queue: &[Entry]) -> Vec<UnsentPoint> {
    queue
        .iter()
        .filter_map(|entry| match entry {
            Entry::Dropped(dropped) => Some(UnsentPoint {
                sandbox: dropped.sandbox,
                name: dropped.name.clone(),
                order: dropped.order,
                layer: dropped.layer,
            }),
            Entry::Layer(_) | Entry::Point(_) | Entry::Drop(_) => None,
        })
        .collect()
}

fn keep_record(queue: &mut Vec<Entry>, forgotten: &[UnsentPoint]) {
    queue.extend(forgotten.iter().map(|point| {
        Entry::Dropped(DroppedEntry {
            sandbox: point.sandbox,
            name: point.name.clone(),
            order: point.order,
            layer: point.layer,
        })
    }));
}

/// Takes out every record equal to one of `seen`. Returns whether the queue
/// changed.
pub(crate) fn acknowledge_dropped(queue: &mut Vec<Entry>, seen: &[UnsentPoint]) -> bool {
    let before = queue.len();
    queue.retain(|entry| match entry {
        Entry::Dropped(dropped) => !seen.iter().any(|point| {
            point.sandbox == dropped.sandbox
                && point.name == dropped.name
                && point.order == dropped.order
                && point.layer == dropped.layer
        }),
        Entry::Layer(_) | Entry::Point(_) | Entry::Drop(_) => true,
    });
    queue.len() != before
}

fn encoded_len(value: &impl Serialize) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

/// The bytes an entry takes of the budget for names, removals and records. A
/// layer's entry takes none: layers have their own limit.
fn waiting_len(entry: &Entry) -> Option<usize> {
    match entry {
        Entry::Layer(_) => None,
        Entry::Point(point) => Some(encoded_len(point)),
        Entry::Drop(drop) => Some(encoded_len(drop)),
        Entry::Dropped(dropped) => Some(encoded_len(dropped)),
    }
}

pub(crate) fn over_limits<'a>(entries: impl Iterator<Item = &'a Entry>) -> bool {
    let (count, bytes) = entries
        .filter_map(waiting_len)
        .fold((0_usize, 0_usize), |(count, bytes), len| {
            (count.saturating_add(1), bytes.saturating_add(len))
        });
    count > MAX_POINTS || bytes > MAX_POINT_BYTES
}

/// Queues a name behind everything already queued, so that it is sent after
/// the rows before it. A name never goes in with a layer's row: after a lost
/// file a repeat of a row call writes no name, and a refused name would hold
/// the row back. A name already waiting for the same sandbox and layer is
/// accepted again with the same order, also when its layer is no longer the
/// newest, so that a repeated call stays good. Anything else with an order not
/// above the highest taken adds nothing. Returns whether the queue changed.
pub(crate) fn note(job: &mut Job, input: &VolumeInput<'_>, new: NewPoint) -> Result<bool, Refused> {
    let NewPoint {
        sandbox,
        name,
        order,
        layer,
    } = new;
    let waiting = points(&job.queue)
        .find(|point| point.sandbox == sandbox && point.name == name && point.layer == layer);
    if waiting.is_some_and(|waiting| waiting.order == order) {
        return Ok(false);
    }
    if job.highest.is_some_and(|highest| order <= highest) {
        let removed = job.queue.iter().any(|entry| match entry {
            Entry::Drop(drop) => {
                drop.sandbox == sandbox && drop.name == name && drop.order >= order
            }
            Entry::Dropped(dropped) => {
                dropped.sandbox == sandbox
                    && dropped.name == name
                    && dropped.order == order
                    && dropped.layer == layer
            }
            Entry::Layer(_) | Entry::Point(_) => false,
        });
        return Err(if removed {
            Refused::Removed(name)
        } else {
            Refused::NotKnown(name)
        });
    }
    if waiting.is_some() {
        return Err(Refused::Changed(name));
    }
    let older = input
        .layers
        .split_last()
        .map_or(&[][..], |(_, older)| older);
    if let Some(layer) = layer
        && older.iter().any(|listed| listed.id == layer)
    {
        return Err(Refused::NotNewest(layer));
    }
    let own = layer.is_some_and(|id| input.layers.iter().any(|layer| layer.id == id));
    let point = Entry::Point(PointEntry {
        sandbox,
        name,
        order,
        layer,
        own,
    });
    if over_limits(job.queue.iter().chain([&point])) {
        return Err(Refused::Full);
    }
    job.queue.push(point);
    job.highest = Some(order);
    Ok(true)
}

/// For each name in order: takes every waiting name with that sandbox and name
/// and an order not above the given one out of the queue, then sees that a
/// removal of at least that order waits. An owed removal of the name keeps its
/// place and takes the higher order; otherwise one goes to the end. The removal
/// is owed whether or not a name was waiting, because the file cannot tell a
/// name never sent from one sent with the answer lost. Returns whether the job
/// changed. On [`Full`] the job is partly changed and must not be written.
pub(crate) fn drop_points(
    job: &mut Job,
    names: &[(SandboxId, PointName, PointOrder)],
) -> Result<bool, Full> {
    let mut changed = false;
    for (sandbox, name, order) in names {
        let before = job.queue.len();
        job.queue.retain(|entry| {
            !matches!(entry, Entry::Point(point) if point.sandbox == *sandbox
                && point.name == *name
                && point.order <= *order)
        });
        changed |= job.queue.len() != before;
        let owed = job.queue.iter_mut().find_map(|entry| match entry {
            Entry::Drop(drop) if drop.sandbox == *sandbox && drop.name == *name => Some(drop),
            _ => None,
        });
        match owed {
            Some(owed) if owed.order >= *order => {}
            Some(owed) => {
                owed.order = *order;
                changed = true;
            }
            None => {
                job.queue.push(Entry::Drop(DropEntry {
                    sandbox: *sandbox,
                    name: name.clone(),
                    order: *order,
                }));
                changed = true;
            }
        }
        if job.highest < Some(*order) {
            job.highest = Some(*order);
            changed = true;
        }
    }
    // Only the end state counts, so that taking a name out makes room.
    if changed && over_limits(job.queue.iter()) {
        return Err(Full);
    }
    Ok(changed)
}

/// Rows, names and removals go first, oldest first; uploads only when none is
/// waiting.
pub(crate) fn decide(job: &Job, dir: &JobDir, input: &VolumeInput<'_>, now_ms: u64) -> Step {
    if now_ms < job.wait.not_before_ms {
        return Step::NotBefore(job.wait.not_before_ms);
    }
    let local = |id: LayerId| input.layers.iter().find(|layer| layer.id == id);
    let to_send = job.queue.iter().find_map(|entry| match entry {
        Entry::Point(point) => Some(Act::Point {
            volume: input.volume,
            node_counter: input.node_counter,
            list_version: input.list_version,
            layer: point.layer,
            sandbox: point.sandbox,
            name: point.name.clone(),
            order: point.order,
        }),
        Entry::Drop(drop) => Some(Act::DropPoint {
            volume: input.volume,
            node_counter: input.node_counter,
            list_version: input.list_version,
            sandbox: drop.sandbox,
            name: drop.name.clone(),
            order: drop.order,
        }),
        Entry::Layer(entry) if entry.row == Row::Unsent => {
            local(entry.id).map(|layer| Act::Commit {
                volume: input.volume,
                node_counter: input.node_counter,
                list_version: input.list_version,
                layer: entry.id,
                size: layer.size,
            })
        }
        Entry::Layer(_) | Entry::Dropped(_) => None,
    });
    let act = to_send.or_else(|| {
        layers(&job.queue)
            .filter(|entry| entry.row == Row::In && !entry.stored)
            .find_map(|entry| local(entry.id))
            .map(|layer| Act::Store {
                volume: input.volume,
                layer: layer.id,
                path: dir.layer_path(layer),
                size: layer.size,
            })
    });
    act.map_or(Step::Nothing, Step::Act)
}

pub(crate) fn unsent(
    queue: &[Entry],
    input: &VolumeInput<'_>,
) -> (Vec<UnsentLayer>, Vec<UnsentPoint>, Vec<UnsentDrop>) {
    let unsent_layers = layers(queue)
        .filter(|entry| entry.row == Row::Unsent)
        .filter_map(|entry| {
            let layer = input.layers.iter().find(|layer| layer.id == entry.id)?;
            Some(UnsentLayer {
                id: entry.id,
                size: layer.size,
            })
        })
        .collect();
    let unsent_points = points(queue).map(unsent_point).collect();
    let unsent_drops = drops(queue)
        .map(|drop| UnsentDrop {
            sandbox: drop.sandbox,
            name: drop.name.clone(),
            order: drop.order,
        })
        .collect();
    (unsent_layers, unsent_points, unsent_drops)
}

pub(crate) fn left(queue: &[Entry]) -> Vec<LeftLayer> {
    layers(queue)
        .filter(|entry| !entry.stored)
        .map(|entry| LeftLayer {
            id: entry.id,
            row_in: entry.row == Row::In,
            since_ms: entry.since_ms,
        })
        .collect()
}

/// Removes the names that point at layers cut from the list. The entries of
/// those layers are already gone: [`sync`] drops what the input lacks. Keeps a
/// record of each name, as [`sync`] does.
pub(crate) fn list_cut(queue: &mut Vec<Entry>, removed: &[LayerId]) -> Vec<UnsentPoint> {
    let mut taken = Vec::new();
    queue.retain(|entry| match entry {
        Entry::Layer(_) => true,
        Entry::Point(point) => {
            let cut = point.layer.is_some_and(|id| removed.contains(&id));
            if cut {
                taken.push(unsent_point(point));
            }
            !cut
        }
        Entry::Drop(_) | Entry::Dropped(_) => true,
    });
    keep_record(queue, &taken);
    taken
}

#[cfg(test)]
mod tests;
