//! The layer ids that a merged layer stands in for. A layer above a run names the newest
//! layer of the run as its parent. The merged layer that replaces the run answers to that
//! id, so that no sealed layer is rewritten. The merged layer names the ids in the user tag
//! of its trailer, and the caller names them again in the proof of the layer. Not in the
//! ported source.

use super::helper::{parse_uuid_field, verify_ht};
use crate::lsmt_file::error::StandInError;
use crate::lsmt_file::io::virtual_file::VirtualFile;
use std::sync::Arc;
use uuid::Uuid;

/// The most ids that one layer stands in for.
pub const MAX_STAND_INS: usize = 15;

/// The first 8 bytes of a tag: the name and the version.
const MAGIC: [u8; 8] = *b"SPSTAND\x01";
/// The byte of the count.
const COUNT_AT: usize = 8;
/// Where the ids start, 16 bytes each.
const IDS_AT: usize = 16;
const TAG_LEN: usize = 256;

/// The ids that one merged layer stands in for: from 1 to [`MAX_STAND_INS`], none of them
/// nil and no one twice. The first is the newest layer of the merged run; the others are
/// those that this layer stood in for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct StandIns {
    count: u8,
    /// The places past `count` hold the nil uuid.
    ids: [Uuid; MAX_STAND_INS],
}

impl StandIns {
    pub fn new(ids: &[Uuid]) -> Result<Self, StandInError> {
        Self::checked(None, ids)
    }

    /// [`Self::new`], with `layer`, the merged layer, in the error where it is known.
    fn checked(layer: Option<Uuid>, ids: &[Uuid]) -> Result<Self, StandInError> {
        if ids.is_empty() {
            return Err(StandInError::Empty { layer });
        }
        let too_many = StandInError::TooMany {
            layer,
            count: ids.len(),
        };
        let count = u8::try_from(ids.len()).map_err(|_| too_many)?;
        let mut held = [Uuid::nil(); MAX_STAND_INS];
        held.get_mut(..ids.len())
            .ok_or(StandInError::TooMany {
                layer,
                count: ids.len(),
            })?
            .copy_from_slice(ids);
        for (at, id) in ids.iter().enumerate() {
            if id.is_nil() {
                return Err(StandInError::NilId { layer });
            }
            if ids.iter().take(at).any(|earlier| earlier == id) {
                return Err(StandInError::Repeated { layer, id: *id });
            }
        }
        Ok(Self { count, ids: held })
    }

    /// The ids. Of a downloaded file, use them only after the digest of the whole file was
    /// checked.
    pub fn ids(&self) -> &[Uuid] {
        self.ids.get(..usize::from(self.count)).unwrap_or_default()
    }

    /// Whether `id` is one of the ids.
    pub fn contains(&self, id: Uuid) -> bool {
        self.ids().contains(&id)
    }

    /// Refuses a set that names `layer`, the layer that stands in.
    pub(super) fn without(self, layer: Uuid) -> Result<Self, StandInError> {
        if self.contains(layer) {
            return Err(StandInError::Repeated {
                layer: Some(layer),
                id: layer,
            });
        }
        Ok(self)
    }
}

/// Whether a layer that names `declared` as its parent may lie on the layer `id` that
/// stands in for `stands`.
pub(super) fn answers_to(declared: Uuid, id: Uuid, stands: Option<&StandIns>) -> bool {
    declared == id || stands.is_some_and(|stands| stands.contains(declared))
}

/// The user tag of the merged layer `layer` that stands in for `ids`, for the merge to
/// write into the header and the trailer. Refuses a nil `layer` and ids that name it.
pub fn stand_in_tag(layer: Uuid, ids: &StandIns) -> Result<[u8; TAG_LEN], StandInError> {
    if layer.is_nil() {
        return Err(StandInError::NilId { layer: Some(layer) });
    }
    let ids = ids.without(layer)?;
    let mut tag = [0; TAG_LEN];
    let (head, body) = tag.split_at_mut(IDS_AT);
    for (to, from) in head.iter_mut().zip(MAGIC.iter().chain([&ids.count])) {
        *to = *from;
    }
    let (slots, _) = body.as_chunks_mut::<16>();
    for (to, id) in slots.iter_mut().zip(ids.ids()) {
        *to = *id.as_bytes();
    }
    Ok(tag)
}

/// The ids in the tag of the layer `layer`: `None` where every byte is zero.
pub(super) fn parse_tag(
    layer: Uuid,
    tag: &[u8; TAG_LEN],
) -> Result<Option<StandIns>, StandInError> {
    if tag.iter().all(|byte| *byte == 0) {
        return Ok(None);
    }
    let malformed = || StandInError::Malformed { layer };
    let (head, body) = tag.split_at(IDS_AT);
    let (magic, rest) = head.split_at(COUNT_AT);
    let (&count, pad) = rest.split_first().ok_or_else(malformed)?;
    if magic != MAGIC || pad.iter().any(|byte| *byte != 0) {
        return Err(malformed());
    }
    let count = usize::from(count);
    if count == 0 {
        return Err(StandInError::Empty { layer: Some(layer) });
    }
    if count > MAX_STAND_INS {
        return Err(StandInError::TooMany {
            layer: Some(layer),
            count,
        });
    }
    let (held, zero) = body.split_at_checked(count * 16).ok_or_else(malformed)?;
    if zero.iter().any(|byte| *byte != 0) {
        return Err(malformed());
    }
    let (slots, _) = held.as_chunks::<16>();
    let ids: Vec<Uuid> = slots.iter().copied().map(Uuid::from_bytes).collect();
    let ids = StandIns::checked(Some(layer), &ids)?;
    ids.without(layer).map(Some)
}

/// The ids that the sealed layer in `file` says it stands in for, from the user tag of its
/// trailer: `None` where the tag is all zero. It reads the last block and checks no proof,
/// so the caller checks first that the file is the one it means.
pub async fn read_stand_ins(file: &Arc<dyn VirtualFile>) -> Result<Option<StandIns>, StandInError> {
    let unread = |source| StandInError::Read {
        layer: None,
        source,
    };
    let size = file.size().await.map_err(unread)?;
    let trailer = verify_ht(file, true, size).await.map_err(unread)?;
    let layer = parse_uuid_field(&trailer.uuid).unwrap_or_else(Uuid::nil);
    if layer.is_nil() {
        return Err(StandInError::NilId { layer: Some(layer) });
    }
    parse_tag(layer, &trailer.user_tag)
}
