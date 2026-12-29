//! Whether the node's list of a sandbox's volumes equals the control plane's
//! stamp.
//!
//! The stamp is what the control plane's database binds to the sandbox when
//! the sandbox is launched: for each volume its bind counter, set once when
//! the volume was reserved for the sandbox, and its command counter, the
//! volume's count of store operations at the moment of the read. The node
//! keeps its own list of the sandbox's volumes, and for each volume the
//! highest command counter that it saw.
//!
//! The two must agree both ways. The stamp and the list hold the same
//! volumes, each with the same bind counter, and no command counter of the
//! stamp is below the highest that the node saw. A launch without a stamp
//! is compared as one with an empty stamp. Nothing here changes the list to
//! fit a stamp: only the control plane repairs.
//!
//! Why two counters: take a volume that was reserved at 7. A detach raises
//! its command counter to 8 and the node sees 8, then the detach fails and
//! the volume stays bound. With the number of the reservation alone, every
//! later launch would send 7, below 8, and be refused for good. So the bind
//! counter says which reservation is meant, and the command counter says how
//! new the stamp is.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

/// One volume of the stamp.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct StampedVolume<Id> {
    pub volume: Id,
    pub bind_counter: u64,
    pub command_counter: u64,
}

/// The highest command counter that the node saw for one volume.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SeenCounter {
    /// The node saw none, so no counter of a stamp is too low, 0 included.
    NoneSeen,
    Highest(u64),
    /// It could not be read. That is never "none seen".
    Unreadable,
}

/// One entry of the node's list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ListedVolume<Id> {
    pub volume: Id,
    pub slot: u8,
    pub bind_counter: u64,
    pub seen: SeenCounter,
}

/// The node's list of a sandbox's volumes, as the caller read it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VolumeList<Id> {
    /// The node has no list for the sandbox.
    Absent,
    /// There may be a list, and it cannot be read. That is never "no
    /// volumes".
    Unreadable,
    Entries(Vec<ListedVolume<Id>>),
}

/// What the caller may do with one volume of a list that equals the stamp.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct VolumeToBind {
    pub slot: u8,
    /// The stamp's command counter. The compare writes nothing. A caller
    /// that accepts the launch records the number, under the volume's lock.
    pub command_counter: u64,
}

/// What a cause says about a launch that is tried again.
///
/// The classes stand in the order of their weight: the class of a whole
/// refusal is the last of them that one of its causes has.
#[derive(Clone, Copy, Debug, Eq, PartialEq, PartialOrd, Ord)]
pub enum StampCauseClass {
    /// A launch with a stamp that is read again can pass.
    RetryCanPass,
    /// The stamp itself, or what it and the list hold, is wrong. A stamp
    /// that is read again is refused too, until something is repaired.
    ///
    /// This speaks of a stamp that was current when it was compared. A
    /// volume that was bound or released after the read gives such a cause
    /// too, and then the next read can pass.
    NeedsRepair,
    /// Something could not be read. The cause does not say whether it can
    /// be read the next time.
    NotKnown,
}

/// Why a list and a stamp were refused.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StampCause {
    /// The stamp names a volume that the node's list does not hold.
    VolumeNotOnNode,
    /// The node's list holds a volume that the stamp does not name.
    VolumeNotInStamp,
    /// Both name the volume, for two different reservations of it.
    BindCounterDiffers,
    /// The stamp's command counter is below the highest that the node saw:
    /// the stamp was read before a command that the node knows of.
    StaleStamp,
    /// The stamp names one volume twice.
    BadStamp,
    /// The list cannot be read, or it holds a volume twice or two volumes
    /// in one slot.
    ListUnreadable,
    /// The highest command counter that the node saw for the volume cannot
    /// be read.
    CounterUnreadable,
}

impl StampCause {
    /// The word of the cause. This is the one place that spells the words.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::VolumeNotOnNode => "volume-not-on-node",
            Self::VolumeNotInStamp => "volume-not-in-stamp",
            Self::BindCounterDiffers => "bind-counter-differs",
            Self::StaleStamp => "stale-stamp",
            Self::BadStamp => "bad-stamp",
            Self::ListUnreadable => "list-unreadable",
            Self::CounterUnreadable => "counter-unreadable",
        }
    }

    /// The class of the cause. Every cause has one: the match has no arm
    /// for the rest.
    #[must_use]
    pub const fn class(self) -> StampCauseClass {
        match self {
            Self::StaleStamp => StampCauseClass::RetryCanPass,
            Self::VolumeNotOnNode
            | Self::VolumeNotInStamp
            | Self::BindCounterDiffers
            | Self::BadStamp => StampCauseClass::NeedsRepair,
            Self::ListUnreadable | Self::CounterUnreadable => StampCauseClass::NotKnown,
        }
    }
}

/// The refusal of a launch. No volume of it may be bound.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum StampRefusal<Id> {
    /// The list as a whole cannot be taken, so no volume is named.
    ListUnreadable,
    /// Every volume that failed, each with its cause, in the order of the
    /// ids.
    Volumes(BTreeMap<Id, StampCause>),
}

impl<Id> StampRefusal<Id> {
    /// The class of the whole refusal: the gravest of its causes. So a retry
    /// can pass only when every volume that failed says so.
    #[must_use]
    pub fn class(&self) -> StampCauseClass {
        match self {
            Self::ListUnreadable => StampCause::ListUnreadable.class(),
            // The compare names at least one volume. A refusal that names
            // none says nothing about a retry.
            Self::Volumes(failed) => failed
                .values()
                .map(|cause| cause.class())
                .max()
                .unwrap_or(StampCauseClass::NotKnown),
        }
    }
}

impl<Id: fmt::Display> fmt::Display for StampRefusal<Id> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ListUnreadable => f.write_str(StampCause::ListUnreadable.as_str()),
            Self::Volumes(failed) => {
                for (at, (volume, cause)) in failed.iter().enumerate() {
                    let gap = if at == 0 { "" } else { ", " };
                    write!(f, "{gap}volume {volume}: {}", cause.as_str())?;
                }
                Ok(())
            }
        }
    }
}

/// Compares the node's list of a sandbox's volumes with the stamp of a
/// launch. `None` for `stamp` is a launch that carries none.
///
/// When they agree, the answer holds every volume of the sandbox. When they
/// do not, it names every volume that failed and none may be bound. A stamp
/// that names a volume twice is refused before the list is looked at.
pub fn compare_with_stamp<Id: Ord + Clone>(
    stamp: Option<&[StampedVolume<Id>]>,
    list: &VolumeList<Id>,
) -> Result<BTreeMap<Id, VolumeToBind>, StampRefusal<Id>> {
    let mut stamped = BTreeMap::new();
    let mut failed = BTreeMap::new();
    for volume in stamp.unwrap_or_default() {
        if stamped.insert(&volume.volume, volume).is_some() {
            failed.insert(volume.volume.clone(), StampCause::BadStamp);
        }
    }
    if !failed.is_empty() {
        return Err(StampRefusal::Volumes(failed));
    }

    let entries = match list {
        // A volume that the stamp names is then not on the node.
        VolumeList::Absent => &[],
        VolumeList::Unreadable => return Err(StampRefusal::ListUnreadable),
        VolumeList::Entries(entries) => entries.as_slice(),
    };
    let mut listed = BTreeMap::new();
    let mut slots = BTreeSet::new();
    for entry in entries {
        if listed.insert(&entry.volume, entry).is_some() || !slots.insert(entry.slot) {
            return Err(StampRefusal::ListUnreadable);
        }
    }

    let mut to_bind = BTreeMap::new();
    for (&id, &volume) in &stamped {
        let compared = listed
            .get(id)
            .ok_or(StampCause::VolumeNotOnNode)
            .and_then(|entry| compare_volume(volume, entry));
        match compared {
            Ok(bind) => {
                to_bind.insert(id.clone(), bind);
            }
            Err(cause) => {
                failed.insert(id.clone(), cause);
            }
        }
    }
    for &id in listed.keys() {
        if !stamped.contains_key(id) {
            failed.insert(id.clone(), StampCause::VolumeNotInStamp);
        }
    }

    if failed.is_empty() {
        Ok(to_bind)
    } else {
        Err(StampRefusal::Volumes(failed))
    }
}

// One volume that both sides name. The age of the stamp comes before the
// bind counters: a stamp from before the volume was released and reserved
// again differs in both, and reading it again is what helps. A retry is
// safe to ask for there: the next read brings the control plane's own bind
// counter, and a bind counter that then differs is still refused.
fn compare_volume<Id>(
    stamped: &StampedVolume<Id>,
    listed: &ListedVolume<Id>,
) -> Result<VolumeToBind, StampCause> {
    let floor = match listed.seen {
        SeenCounter::NoneSeen => None,
        SeenCounter::Highest(counter) => Some(counter),
        SeenCounter::Unreadable => return Err(StampCause::CounterUnreadable),
    };
    if floor.is_some_and(|floor| stamped.command_counter < floor) {
        return Err(StampCause::StaleStamp);
    }
    if stamped.bind_counter != listed.bind_counter {
        return Err(StampCause::BindCounterDiffers);
    }
    Ok(VolumeToBind {
        slot: listed.slot,
        command_counter: stamped.command_counter,
    })
}

#[cfg(test)]
mod tests {
    use super::SeenCounter::{Highest, NoneSeen, Unreadable};
    use super::StampCause::{
        BadStamp, BindCounterDiffers, CounterUnreadable, StaleStamp, VolumeNotInStamp,
        VolumeNotOnNode,
    };
    use super::*;

    type Compared = Result<BTreeMap<&'static str, VolumeToBind>, StampRefusal<&'static str>>;

    fn stamped(
        volume: &'static str,
        bind_counter: u64,
        command_counter: u64,
    ) -> StampedVolume<&'static str> {
        StampedVolume {
            volume,
            bind_counter,
            command_counter,
        }
    }

    fn listed(
        volume: &'static str,
        slot: u8,
        bind_counter: u64,
        seen: SeenCounter,
    ) -> ListedVolume<&'static str> {
        ListedVolume {
            volume,
            slot,
            bind_counter,
            seen,
        }
    }

    fn compare(
        stamp: &[StampedVolume<&'static str>],
        list: &[ListedVolume<&'static str>],
    ) -> Compared {
        compare_with_stamp(Some(stamp), &VolumeList::Entries(list.to_vec()))
    }

    fn bound(volumes: &[(&'static str, u8, u64)]) -> Compared {
        Ok(volumes
            .iter()
            .map(|&(volume, slot, command_counter)| {
                let bind = VolumeToBind {
                    slot,
                    command_counter,
                };
                (volume, bind)
            })
            .collect())
    }

    fn refused(volumes: &[(&'static str, StampCause)]) -> Compared {
        Err(StampRefusal::Volumes(volumes.iter().copied().collect()))
    }

    #[test]
    fn a_list_that_equals_the_stamp_gives_each_volume_its_slot_and_stamped_counter() {
        let stamp = [stamped("b", 4, 6), stamped("a", 7, 7)];
        let list = [listed("a", 1, 7, Highest(7)), listed("b", 0, 4, Highest(5))];

        assert_eq!(compare(&stamp, &list), bound(&[("a", 1, 7), ("b", 0, 6)]));
    }

    #[test]
    fn a_volume_whose_detach_failed_passes_with_the_counter_of_that_detach_or_a_later_one() {
        // Reserved at 7. The detach raised the counter to 8 and failed, so
        // the volume stays bound under 7.
        let list = [listed("a", 0, 7, Highest(8))];

        for command_counter in [8, 9] {
            assert_eq!(
                compare(&[stamped("a", 7, command_counter)], &list),
                bound(&[("a", 0, command_counter)]),
            );
        }
    }

    #[test]
    fn a_stamp_with_a_command_counter_below_the_highest_seen_is_stale() {
        let list = [listed("a", 0, 7, Highest(8))];

        assert_eq!(
            compare(&[stamped("a", 7, 7)], &list),
            refused(&[("a", StaleStamp)])
        );
    }

    #[test]
    fn a_volume_that_only_the_stamp_names_is_not_on_the_node() {
        let stamp = [stamped("a", 7, 7), stamped("b", 3, 3)];
        let list = [listed("a", 0, 7, NoneSeen)];

        assert_eq!(compare(&stamp, &list), refused(&[("b", VolumeNotOnNode)]));
    }

    #[test]
    fn a_volume_that_only_the_list_holds_is_not_in_the_stamp() {
        let stamp = [stamped("a", 7, 7)];
        let list = [listed("a", 0, 7, NoneSeen), listed("b", 1, 3, NoneSeen)];

        assert_eq!(compare(&stamp, &list), refused(&[("b", VolumeNotInStamp)]));
    }

    #[test]
    fn a_bind_counter_above_or_below_the_listed_one_is_refused() {
        let list = [listed("a", 0, 7, Highest(9))];

        for bind_counter in [6, 8] {
            assert_eq!(
                compare(&[stamped("a", bind_counter, 9)], &list),
                refused(&[("a", BindCounterDiffers)]),
                "{bind_counter}"
            );
        }
    }

    #[test]
    fn a_stamp_that_is_old_and_of_another_reservation_is_stale() {
        let list = [listed("a", 0, 10, Highest(10))];

        assert_eq!(
            compare(&[stamped("a", 7, 8)], &list),
            refused(&[("a", StaleStamp)])
        );
    }

    #[test]
    fn a_whole_refusal_has_the_class_of_its_gravest_cause() {
        use StampCauseClass::{NeedsRepair, NotKnown, RetryCanPass};
        // Volumes that are stale, of another reservation, or without a
        // counter that can be read. The gravest stands first in one list and
        // last in another.
        let stale = |volume, slot| listed(volume, slot, 1, Highest(9));
        let other = |volume, slot| listed(volume, slot, 2, NoneSeen);
        let unread = |volume, slot| listed(volume, slot, 1, Unreadable);
        let cases = [
            (vec![stale("a", 0)], RetryCanPass),
            (vec![stale("a", 0), stale("b", 1)], RetryCanPass),
            (vec![stale("a", 0), other("b", 1)], NeedsRepair),
            (vec![other("a", 0), stale("b", 1)], NeedsRepair),
            (vec![stale("a", 0), unread("b", 1)], NotKnown),
            (vec![unread("a", 0), stale("b", 1)], NotKnown),
            (vec![unread("a", 0), other("b", 1)], NotKnown),
            (vec![other("a", 0), unread("b", 1)], NotKnown),
        ];

        for (list, class) in cases {
            let stamp: Vec<_> = list
                .iter()
                .map(|entry| stamped(entry.volume, 1, 1))
                .collect();
            let refusal = compare(&stamp, &list).unwrap_err();
            assert_eq!(refusal.class(), class, "{refusal}");
        }
        assert_eq!(StampRefusal::<&str>::ListUnreadable.class(), NotKnown);
    }

    #[test]
    fn a_launch_without_a_stamp_is_compared_as_one_with_an_empty_stamp() {
        let empty = VolumeList::Entries(Vec::new());
        let one = VolumeList::Entries(vec![listed("a", 0, 7, NoneSeen)]);

        for stamp in [None, Some(&[][..])] {
            assert_eq!(compare_with_stamp(stamp, &empty), bound(&[]));
            assert_eq!(
                compare_with_stamp(stamp, &one),
                refused(&[("a", VolumeNotInStamp)])
            );
        }
    }

    #[test]
    fn an_absent_list_holds_no_volume() {
        let absent = VolumeList::Absent;
        let stamp = [stamped("a", 7, 7), stamped("b", 3, 3)];

        assert_eq!(compare_with_stamp(None, &absent), bound(&[]));
        assert_eq!(compare_with_stamp(Some(&[]), &absent), bound(&[]));
        assert_eq!(
            compare_with_stamp(Some(&stamp), &absent),
            refused(&[("a", VolumeNotOnNode), ("b", VolumeNotOnNode)])
        );
    }

    #[test]
    fn a_list_that_cannot_be_read_is_refused_also_with_an_empty_stamp() {
        let unreadable = VolumeList::Unreadable;
        let stamp = [stamped("a", 7, 7)];

        for stamp in [None, Some(&[][..]), Some(&stamp[..])] {
            assert_eq!(
                compare_with_stamp(stamp, &unreadable),
                Err(StampRefusal::ListUnreadable),
                "{stamp:?}"
            );
        }
    }

    #[test]
    fn a_list_with_a_volume_twice_or_two_volumes_in_one_slot_cannot_be_read() {
        let stamp = [stamped("a", 7, 7), stamped("b", 3, 3)];
        let a = listed("a", 0, 7, NoneSeen);
        let broken = [
            vec![a.clone(), a.clone(), listed("b", 1, 3, NoneSeen)],
            vec![a.clone(), listed("a", 2, 7, NoneSeen)],
            vec![a, listed("b", 0, 3, NoneSeen)],
        ];

        for list in broken {
            assert_eq!(
                compare(&stamp, &list),
                Err(StampRefusal::ListUnreadable),
                "{list:?}"
            );
        }
    }

    #[test]
    fn a_stamp_that_names_a_volume_twice_is_refused_before_the_list_is_looked_at() {
        let stamp = [stamped("a", 7, 7), stamped("b", 3, 3), stamped("a", 7, 7)];

        for list in [VolumeList::Absent, VolumeList::Unreadable] {
            assert_eq!(
                compare_with_stamp(Some(&stamp), &list),
                refused(&[("a", BadStamp)]),
                "{list:?}"
            );
        }
    }

    #[test]
    fn a_counter_that_cannot_be_read_refuses() {
        // Also a stamp with the largest counter, which no readable counter
        // could be above.
        for command_counter in [0, u64::MAX] {
            assert_eq!(
                compare(
                    &[stamped("a", 7, command_counter)],
                    &[listed("a", 0, 7, Unreadable)]
                ),
                refused(&[("a", CounterUnreadable)]),
                "{command_counter}"
            );
        }
    }

    #[test]
    fn counters_are_compared_from_zero_to_the_largest_number() {
        let at = |command_counter, seen| {
            compare(
                &[stamped("a", u64::MAX, command_counter)],
                &[listed("a", 0, u64::MAX, seen)],
            )
        };

        assert_eq!(at(0, NoneSeen), bound(&[("a", 0, 0)]));
        assert_eq!(at(0, Highest(0)), bound(&[("a", 0, 0)]));
        assert_eq!(at(0, Highest(1)), refused(&[("a", StaleStamp)]));
        assert_eq!(
            at(u64::MAX, Highest(u64::MAX)),
            bound(&[("a", 0, u64::MAX)])
        );
        assert_eq!(
            at(u64::MAX - 1, Highest(u64::MAX)),
            refused(&[("a", StaleStamp)])
        );
    }

    #[test]
    fn one_volume_that_fails_refuses_the_launch_and_only_it_is_named() {
        let stamp = [stamped("a", 7, 7), stamped("b", 3, 3)];
        let list = [listed("a", 0, 7, Highest(7)), listed("b", 1, 3, Highest(4))];

        assert_eq!(compare(&stamp, &list), refused(&[("b", StaleStamp)]));
    }

    #[test]
    fn failed_volumes_are_named_in_the_order_of_their_ids() {
        let mut stamp = vec![stamped("c", 1, 1), stamped("a", 2, 2), stamped("d", 4, 4)];
        let mut list = vec![
            listed("d", 0, 4, NoneSeen),
            listed("b", 1, 5, NoneSeen),
            listed("a", 2, 3, NoneSeen),
        ];

        for _ in 0..2 {
            let refusal = compare(&stamp, &list).unwrap_err();
            assert_eq!(
                refusal.to_string(),
                "volume a: bind-counter-differs, volume b: volume-not-in-stamp, \
                 volume c: volume-not-on-node"
            );
            stamp.reverse();
            list.reverse();
        }
        assert_eq!(
            StampRefusal::<&str>::ListUnreadable.to_string(),
            "list-unreadable"
        );
    }

    /// The place of a cause in the table. The match has no arm for the rest,
    /// so a new cause does not compile before it is given a place here and,
    /// by the test, a row in the table.
    const fn place(cause: StampCause) -> usize {
        match cause {
            StampCause::VolumeNotOnNode => 0,
            StampCause::VolumeNotInStamp => 1,
            StampCause::BindCounterDiffers => 2,
            StampCause::StaleStamp => 3,
            StampCause::BadStamp => 4,
            StampCause::ListUnreadable => 5,
            StampCause::CounterUnreadable => 6,
        }
    }

    #[test]
    fn every_cause_has_its_word_and_its_class() {
        use StampCauseClass::{NeedsRepair, NotKnown, RetryCanPass};
        let table = [
            (VolumeNotOnNode, "volume-not-on-node", NeedsRepair),
            (VolumeNotInStamp, "volume-not-in-stamp", NeedsRepair),
            (BindCounterDiffers, "bind-counter-differs", NeedsRepair),
            (StaleStamp, "stale-stamp", RetryCanPass),
            (BadStamp, "bad-stamp", NeedsRepair),
            (StampCause::ListUnreadable, "list-unreadable", NotKnown),
            (CounterUnreadable, "counter-unreadable", NotKnown),
        ];

        for (at, (cause, word, class)) in table.into_iter().enumerate() {
            assert_eq!(place(cause), at, "{word}");
            assert_eq!(cause.as_str(), word);
            assert_eq!(cause.class(), class, "{word}");
        }
    }
}
