//! The calls a holder of the volume's lock makes.

use crate::file::{self, Loaded};
use crate::queue::{self, Job, Refused};
use crate::{
    Decision, Error, InputError, JobDir, LayerId, Left, NewPoint, PointName, PointOrder, Report,
    SandboxId, Unsent, UnsentPoint, VolumeInput,
};

struct Opened {
    job: Job,
    report: Report,
    /// The file on disk no longer says what `job` says.
    dirty: bool,
}

fn open(dir: &JobDir, input: &VolumeInput<'_>, now_ms: u64) -> Result<Opened, Error> {
    input.check()?;
    let (mut job, unreadable) = match file::load(dir, input.volume, input.bind_counter)? {
        Loaded::Job(job) => (job, None),
        Loaded::Unreadable(reason) => (Job::default(), Some(reason)),
        Loaded::Newer { found } => return Err(InputError::NewerBindCounter { found }.into()),
        Loaded::Moved => return Err(Error::Moved),
        Loaded::NewerVersion { found } => return Err(Error::NewerVersion { found }),
    };
    let synced = queue::sync(&mut job.queue, input, now_ms)?;
    let dirty = unreadable.is_some() || synced.changed();
    let report = Report {
        unreadable,
        dropped_layers: synced.dropped_layers.clone(),
        dropped_points: queue::dropped(&job.queue),
    };
    Ok(Opened { job, report, dirty })
}

fn save(dir: &JobDir, input: &VolumeInput<'_>, job: Job) -> Result<(), Error> {
    file::store(dir, input.volume, input.bind_counter, job)?;
    Ok(())
}

// Every call takes `now_ms`, the caller's wall clock in milliseconds. A layer
// seen for the first time is stamped with it.

/// Takes in the layers of a new seal and, if given, a checkpoint name with
/// its sandbox, its order and the layer it points at. When this returns `Ok`,
/// the file holds both.
///
/// A name is sent on its own, after the rows of the layers queued before it.
/// It may point at the newest layer of the input, at a layer that is not in
/// the input, but not one that [`list_cut`] took out, or at no layer. A new
/// point needs an order higher than every one the volume has given before, see
/// [`PointOrder`](crate::PointOrder).
///
/// A name is waiting for a sandbox and a layer: the same three with the same
/// order are not queued twice, and giving them again is accepted even after
/// newer layers. With another order that is above the highest one taken, the
/// call fails with [`InputError::PointChanged`]. Any other order that is not
/// above the highest one taken adds nothing and fails: with
/// [`InputError::PointRemoved`] when a removal of the name at its order or a
/// higher one is owed, or the name is dropped and not yet acknowledged (the
/// same sandbox, order and layer), and with [`InputError::PointNotKnown`]
/// otherwise. That holds too for a name that this very call finds dropped. A
/// refused call writes nothing, its layers included: the caller may repeat it
/// without the name. The same name of another sandbox is another name.
///
/// [`Error::Full`] means that nothing was written: neither the name nor the new
/// layers of this call. The next call that writes takes those layers in.
/// [`acknowledge_dropped`] may make room.
pub fn note(
    dir: &JobDir,
    input: &VolumeInput<'_>,
    point: Option<NewPoint>,
    now_ms: u64,
) -> Result<Report, Error> {
    let mut opened = open(dir, input, now_ms)?;
    if let Some(point) = point {
        opened.dirty |=
            queue::note(&mut opened.job, input, point).map_err(|refused| match refused {
                Refused::Full => Error::Full,
                Refused::NotNewest(layer) => InputError::PointNotNewest { layer }.into(),
                Refused::Changed(name) => InputError::PointChanged { name }.into(),
                Refused::Removed(name) => InputError::PointRemoved { name }.into(),
                Refused::NotKnown(name) => InputError::PointNotKnown { name }.into(),
            })?;
    }
    if opened.dirty {
        save(dir, input, opened.job)?;
    }
    Ok(opened.report)
}

/// Records that these checkpoint names are to be removed for these sandboxes,
/// after the layers of the input are taken in as [`note`] does. When this
/// returns `Ok`, the file holds all of it.
///
/// A removal names a sandbox, a name and the order of the point to remove.
/// Every waiting name of that sandbox and name with an order not above it is
/// taken out, whatever layer it points at, so it is never sent. A higher one
/// stays. One removal per sandbox and name is owed, also when no such name was
/// waiting: the name may have been sent and the answer lost. A new one is
/// queued behind everything already queued; one already owed keeps its place
/// and takes the higher order. No layer's loss, [`list_cut`] or later name
/// takes a removal out. A repeat changes nothing while the removal is owed;
/// see the crate's limits for a repeat after it has left the file.
///
/// [`Error::Full`] means that nothing was written. Removals count with the
/// waiting names, and with the dropped names not yet acknowledged, against
/// [`MAX_POINTS`](crate::MAX_POINTS) and
/// [`MAX_POINT_BYTES`](crate::MAX_POINT_BYTES), as the queue would be after the
/// whole call.
///
/// Owed removals live only in the progress file. If it is lost, unreadable or
/// under a lower bind counter, they are lost with the waiting names. The
/// [`Report`] says so for an unreadable file only, and only in an answer: if
/// the write that replaces the file lands and its directory sync then fails,
/// the call is an error and a repeat no longer says why.
pub fn drop_points(
    dir: &JobDir,
    input: &VolumeInput<'_>,
    names: &[(SandboxId, PointName, PointOrder)],
    now_ms: u64,
) -> Result<Report, Error> {
    let mut opened = open(dir, input, now_ms)?;
    opened.dirty |=
        queue::drop_points(&mut opened.job, names).map_err(|queue::Full| Error::Full)?;
    if opened.dirty {
        save(dir, input, opened.job)?;
    }
    Ok(opened.report)
}

/// Says the one thing to do now. `now_ms` is the time on the caller's clock,
/// in milliseconds.
pub fn decide(dir: &JobDir, input: &VolumeInput<'_>, now_ms: u64) -> Result<Decision, Error> {
    let opened = open(dir, input, now_ms)?;
    let step = queue::decide(&opened.job, dir, input, now_ms);
    if opened.dirty {
        save(dir, input, opened.job)?;
    }
    Ok(Decision {
        step,
        report: opened.report,
    })
}

/// Lists the rows, names and removals not yet sent. Writes nothing.
pub fn unsent(dir: &JobDir, input: &VolumeInput<'_>, now_ms: u64) -> Result<Unsent, Error> {
    let opened = open(dir, input, now_ms)?;
    let (layers, points, drops) = queue::unsent(&opened.job.queue, input);
    Ok(Unsent {
        layers,
        points,
        drops,
        report: opened.report,
    })
}

/// Lists the layers not yet uploaded and marked stored, oldest first. Writes
/// nothing, so a layer the file has not seen yet is reported as first seen at
/// `now_ms`.
pub fn left(dir: &JobDir, input: &VolumeInput<'_>, now_ms: u64) -> Result<Left, Error> {
    let opened = open(dir, input, now_ms)?;
    Ok(Left {
        layers: queue::left(&opened.job.queue),
        report: opened.report,
    })
}

/// Forgets layers that were taken out of the volume's layer list, and every
/// name that points at them. The input must no longer hold those layers. The
/// report names each name taken out, until [`acknowledge_dropped`] is told of
/// it. No name may be given for a layer once it was cut. After a layer has left
/// the list, the caller repeats `list_cut` with its ID before the next
/// [`decide`], also after a restart.
pub fn list_cut(
    dir: &JobDir,
    input: &VolumeInput<'_>,
    removed: &[LayerId],
    now_ms: u64,
) -> Result<Report, Error> {
    let mut opened = open(dir, input, now_ms)?;
    let listed = |id: &&LayerId| input.layers.iter().any(|layer| layer.id == **id);
    if let Some(&layer) = removed.iter().find(listed) {
        return Err(InputError::StillListed { layer }.into());
    }
    opened.dirty |= !queue::list_cut(&mut opened.job.queue, removed).is_empty();
    opened.report.dropped_points = queue::dropped(&opened.job.queue);
    if opened.dirty {
        save(dir, input, opened.job)?;
    }
    Ok(opened.report)
}

/// Says that the caller has recorded these dropped names, taken from a
/// [`Report`], so that they are no longer kept or reported. A name that is not
/// on record is passed over, so the call is safe to repeat. The report holds
/// the dropped names still on record.
///
/// While the file lasts, a dropped name is never queued again, so the same
/// sandbox, name, order and layer always mean the same record.
///
/// The layers of the input are taken in as [`note`] does. A name this call
/// finds to be dropped can be acknowledged by the same call.
pub fn acknowledge_dropped(
    dir: &JobDir,
    input: &VolumeInput<'_>,
    seen: &[UnsentPoint],
    now_ms: u64,
) -> Result<Report, Error> {
    let mut opened = open(dir, input, now_ms)?;
    opened.dirty |= queue::acknowledge_dropped(&mut opened.job.queue, seen);
    opened.report.dropped_points = queue::dropped(&opened.job.queue);
    if opened.dirty {
        save(dir, input, opened.job)?;
    }
    Ok(opened.report)
}

#[cfg(test)]
mod tests;
