//! The record's steps of a seal that switches the write file of a serving
//! volume. The record names the coming write file and the lengths of the old
//! one before the seal's first byte, so that a seal that does not finish can
//! be undone.

use uuid::Uuid;

use super::{Identity, NewWrite, RecordDir, SealedLayer, keep_first};
use crate::{ComingWrite, Layer, MAX_LAYERS, Phase, Record, RecordError, WriteFile};

impl RecordDir {
    /// Writes [`Record::held_seal`]. The caller calls this before it asks a
    /// program to hold writes, so that whoever finds the record can tell
    /// that program to let them go on.
    ///
    /// The ID of `next` is the ID of the seal. The refusals are those of
    /// [`RecordDir::begin_seal`], so that a seal which the record cannot take
    /// holds no write; another seal ID
    /// or an unfinished seal is [`RecordError::SealUnfinished`]. The same
    /// call again is a repeat.
    pub fn open_seal(
        &self,
        identity: &Identity<'_>,
        expected_write: Uuid,
        next: &NewWrite,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            self.takes_seal(record, expected_write)?;
            let seal = next.id;
            if record.coming_write.is_some() || record.held_seal.is_some_and(|held| held != seal) {
                return Err(RecordError::SealUnfinished);
            }
            takes_new_file(record, seal, &next.data, &next.index)?;
            record.held_seal = Some(seal);
            Ok(())
        })
        .map(drop)
    }

    /// Whether the go-on of `seal` may be sent: the record holds the ID and
    /// names no coming write file, so no request to seal is without an
    /// answer. `Ok` also means that the record is synced as it was read.
    ///
    /// Another ID, or none, is [`RecordError::NoSuchSeal`], and a coming
    /// write file is [`RecordError::SealUnfinished`].
    pub fn may_go_on(&self, identity: &Identity<'_>, seal: Uuid) -> Result<(), RecordError> {
        self.change(identity, |record| {
            if record.held_seal != Some(seal) {
                return Err(RecordError::NoSuchSeal);
            }
            if record.coming_write.is_some() {
                return Err(RecordError::SealUnfinished);
            }
            Ok(())
        })
        .map(drop)
    }

    /// Takes [`Record::held_seal`] away, after the program answered the
    /// go-on of `seal` or is proven dead. A record in any phase takes it.
    ///
    /// A record with no such field is a repeat. Another seal is
    /// [`RecordError::NoSuchSeal`], and a seal that has not finished is
    /// [`RecordError::SealUnfinished`].
    pub fn close_seal(&self, identity: &Identity<'_>, seal: Uuid) -> Result<(), RecordError> {
        self.change(identity, |record| {
            match record.held_seal {
                None => return Ok(()),
                Some(held) if held != seal => return Err(RecordError::NoSuchSeal),
                Some(_) => {}
            }
            if record.coming_write.is_some() {
                return Err(RecordError::SealUnfinished);
            }
            record.held_seal = None;
            Ok(())
        })
        .map(drop)
    }

    /// The checks of a step that starts or goes on with a seal.
    fn takes_seal(&self, record: &Record, expected_write: Uuid) -> Result<(), RecordError> {
        if let Phase::Failed(reason) = record.phase {
            return Err(RecordError::VolumeFailed(reason));
        }
        if record.write.id != expected_write {
            return Err(RecordError::NotTheWriteFile);
        }
        self.refuse_marked()?;
        if record.phase != Phase::Serving {
            let phase = record.phase;
            return Err(RecordError::NotServing { phase });
        }
        Ok(())
    }

    /// Writes [`Record::coming_write`]. The caller calls this after a sync of
    /// the write file ended well with the writes held, and before the seal
    /// writes its first byte.
    ///
    /// Only a serving record takes it: another phase is
    /// [`RecordError::NotServing`], a failed one
    /// [`RecordError::VolumeFailed`]. The same call again is a repeat, and
    /// another one while a seal has not finished is
    /// [`RecordError::SealUnfinished`]. The new file's ID and names are none
    /// that the record uses already, and the ID is that of
    /// [`Record::held_seal`], else the answer is [`RecordError::NoSuchSeal`].
    pub fn begin_seal(
        &self,
        identity: &Identity<'_>,
        expected_write: Uuid,
        coming: ComingWrite,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            self.takes_seal(record, expected_write)?;
            match &record.coming_write {
                Some(there) if *there == coming => return Ok(()),
                Some(_) => return Err(RecordError::SealUnfinished),
                None => {}
            }
            takes_new_file(record, coming.id, &coming.data, &coming.index)?;
            if record.held_seal != Some(coming.id) {
                return Err(RecordError::NoSuchSeal);
            }
            record.coming_write = Some(coming);
            Ok(())
        })
        .map(drop)
    }

    /// Ends the unfinished seal: in one rename the sealed write file becomes
    /// the last layer and the coming file the write file. The caller calls
    /// this only after a sync of the sealed data file ended well.
    ///
    /// The same call again is a repeat, also when the layer got a key or was
    /// marked stored since, and also on a failed record. A record with no
    /// such unfinished seal is [`RecordError::NoSuchSeal`]. A failed record
    /// finishes no seal: [`RecordError::VolumeFailed`]. A record in phase
    /// stopping without [`Record::flushed_at_stop`] finishes none either:
    /// [`RecordError::NotFlushed`]. The seal takes that mark away with the
    /// write file that it was about.
    pub fn finish_seal(
        &self,
        identity: &Identity<'_>,
        expected_write: Uuid,
        sealed: SealedLayer,
        next: Uuid,
    ) -> Result<(), RecordError> {
        if sealed.id != expected_write {
            return Err(RecordError::SealedLayerId);
        }
        let layer = Layer {
            id: sealed.id,
            size: sealed.size,
            key: sealed.key,
            stored: false,
            object: None,
            local: Some(sealed.local),
        };
        let shown = layer.clone();
        let sealed_before = |last: &Layer| {
            let mut asked = shown.clone();
            asked.key = asked.key.or_else(|| last.key.clone());
            asked.stored = last.stored;
            asked.object = last.object.clone();
            *last == asked
        };
        self.change(identity, |record| {
            let write = match &record.coming_write {
                Some(coming) if coming.id == next => WriteFile {
                    id: coming.id,
                    parent: Some(layer.id),
                    data: coming.data.clone(),
                    index: coming.index.clone(),
                },
                // The repeat: the record shows the result already.
                None if record.write.id == next
                    && record.layers.last().is_some_and(sealed_before) =>
                {
                    return Ok(());
                }
                _ => return Err(RecordError::NoSuchSeal),
            };
            self.push_sealed(record, expected_write, layer, write)?;
            record.coming_write = None;
            Ok(())
        })
        .map(drop)
    }

    /// Takes [`Record::coming_write`] away: nothing of the seal is left in
    /// the write file, or the hold of the writes ended before the seal
    /// began. The write file stays the write file. The caller calls this
    /// before the next write.
    ///
    /// A record with no unfinished seal is a repeat. A failed record keeps
    /// the field: [`RecordError::VolumeFailed`].
    pub fn drop_seal(
        &self,
        identity: &Identity<'_>,
        expected_write: Uuid,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            if record.write.id != expected_write {
                return Err(RecordError::NotTheWriteFile);
            }
            if record.coming_write.is_none() {
                return Ok(());
            }
            if let Phase::Failed(reason) = record.phase {
                return Err(RecordError::VolumeFailed(reason));
            }
            self.refuse_marked()?;
            record.coming_write = None;
            Ok(())
        })
        .map(drop)
    }

    /// Writes [`ComingWrite::syncing`] of the unfinished seal of the write
    /// file `expected_write`. With no unfinished seal it is
    /// [`RecordError::NoSuchSeal`].
    pub fn set_seal_syncing(
        &self,
        identity: &Identity<'_>,
        expected_write: Uuid,
        syncing: bool,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            if record.write.id != expected_write {
                return Err(RecordError::NotTheWriteFile);
            }
            let coming = record.coming_write.as_mut();
            coming.ok_or(RecordError::NoSuchSeal)?.syncing = syncing;
            Ok(())
        })
        .map(drop)
    }

    /// Gives the file of the sealed layer `layer` its digest, when the record
    /// does not hold one. The first digest stays: the same one again is a
    /// repeat, another one is [`RecordError::LayerDiffers`].
    pub fn set_layer_digest(
        &self,
        identity: &Identity<'_>,
        layer: Uuid,
        digest: &str,
    ) -> Result<(), RecordError> {
        self.change(identity, |record| {
            let found = record.layers.iter_mut().find(|here| here.id == layer);
            let found = found.ok_or(RecordError::NoLayer)?;
            let local = found.local.as_mut().ok_or(RecordError::NoLayerFile)?;
            keep_first(&mut local.digest, digest)
        })
        .map(drop)
    }
}

/// The rules on the file that a seal brings: room for one more layer, and an
/// ID and names that are new and that a record takes.
fn takes_new_file(record: &Record, id: Uuid, data: &str, index: &str) -> Result<(), RecordError> {
    if record.layers.len() >= MAX_LAYERS {
        return Err(RecordError::LayersFull);
    }
    if uses(record, id, data, index) {
        return Err(RecordError::UsedAgain);
    }
    let mut with = record.clone();
    with.coming_write = Some(ComingWrite {
        id,
        data: data.to_owned(),
        index: index.to_owned(),
        old_data_len: 0,
        old_index_len: 0,
        virtual_size: 0,
        syncing: false,
    });
    with.check().map_err(RecordError::Invalid)
}

/// Whether the record uses the ID or a file name of the new file already.
fn uses(record: &Record, id: Uuid, data: &str, index: &str) -> bool {
    let mut ids = record.layers.iter().map(|layer| layer.id);
    let local = record
        .layers
        .iter()
        .filter_map(|layer| layer.local.as_ref());
    let mut names = local
        .map(|local| &local.file)
        .chain([&record.write.data, &record.write.index]);
    record.write.id == id
        || ids.any(|used| used == id)
        || data == index
        || names.any(|name| name == data || name == index)
}
