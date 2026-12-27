//! Random walks over every move of one volume, checked after each against a
//! small model. A failure prints its seed.

use std::collections::BTreeSet;

use uuid::Uuid;

use super::support::{Call, FENCE, Fault, Volume, layer};
use tokio::sync::watch;

use crate::{
    Act, ActKind, Committed, Done, Error, ListLayer, Stage, Status, TakeUp, merged_file_name,
};

/// The seeds of one test function. The functions run side by side.
const WALKS_PER_PART: u64 = 200;
const EVENTS: usize = 60;

/// `SplitMix64`.
struct Random(u64);

impl Random {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % bound
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

#[derive(Default)]
struct Model {
    offered: BTreeSet<Uuid>,
    /// Merged ids of jobs whose register act was handed out.
    register_given: BTreeSet<Uuid>,
    register_refused: BTreeSet<Uuid>,
    /// Committed uploads.
    uploaded: BTreeSet<Uuid>,
    dropped: BTreeSet<Uuid>,
    adopted: BTreeSet<Uuid>,
    offer_refused: BTreeSet<Uuid>,
    clear_refused: BTreeSet<Uuid>,
    /// The merged id and run of the job of the volume.
    job: Option<(Uuid, Vec<Uuid>)>,
    late: usize,
    differed: usize,
}

struct Walk {
    v: Volume,
    random: Random,
    model: Model,
    act: Option<Act>,
    done: Option<Done>,
    next_layer: u128,
    watched: watch::Receiver<Status>,
}

impl Walk {
    fn new(seed: u64) -> Self {
        let mut v = Volume::new(Vec::new());
        // An act that the walk loses is a try, so a step gets one more.
        v.config.max_tries = 4.try_into().unwrap();
        v.restart().unwrap();
        let watched = v.merge().watch_status();
        let mut walk = Self {
            v,
            watched,
            random: Random(seed),
            model: Model::default(),
            act: None,
            done: None,
            next_layer: 0,
        };
        for _ in 0..6 {
            walk.push_layer();
        }
        walk
    }

    fn push_layer(&mut self) {
        self.next_layer += 1;
        let size = 1 + self.random.below(100);
        let point = self.random.one_in(8);
        self.v.list.push(layer(self.next_layer, size, point));
    }

    /// Reads the job from its file, which is what a stop leaves.
    fn observe(&mut self) {
        self.model.job = self.v.job_file().map(|file| {
            let read = |value: &serde_json::Value| -> Uuid {
                serde_json::from_value(value.clone()).unwrap()
            };
            let run = file["run"].as_array().unwrap().iter().map(read).collect();
            (read(&file["merged"]), run)
        });
    }

    fn restart(&mut self) {
        self.act = None;
        self.done = None;
        let before = self.model.job.clone();
        let found = self.v.restart().unwrap();
        self.watched = self.v.merge().watch_status();
        match found {
            TakeUp::Adopted(merged) => {
                self.model.adopted.insert(merged);
            }
            TakeUp::Dropped => {
                self.model.dropped.insert(before.unwrap().0);
            }
            TakeUp::NoJob | TakeUp::Goes(_) => {}
            TakeUp::Moved => panic!("the walk never marks a volume as moved"),
        }
    }

    fn decide(&mut self) {
        let waiting = self.act.is_some() || self.done.is_some();
        let had = self.model.job.clone();
        let act = self.v.decide();
        self.observe();
        if waiting {
            assert!(act.is_none(), "two acts in flight");
        }
        if let (Some((merged, run)), Some(ActKind::Build(build))) =
            (&had, act.as_ref().map(Act::kind))
        {
            assert_eq!((build.merged, run.len()), (*merged, build.run.len()));
        }
        // A job that decide dropped itself: its run is no longer whole.
        if let Some((merged, _)) = had
            && self
                .v
                .merge()
                .job()
                .is_none_or(|(stage, now)| now != merged || stage == Stage::Dropping)
        {
            self.model.dropped.insert(merged);
        }
        if let Some(act) = act {
            if let ActKind::Register(call) = act.kind() {
                assert_eq!(call.fence, FENCE);
                self.model.register_given.insert(call.merged);
            }
            self.act = Some(act);
        }
    }

    async fn run(&mut self) {
        if let Some(act) = self.act.take() {
            self.done = Some(self.v.run(act).await);
        }
    }

    fn commit(&mut self) {
        let Some(done) = self.done.take() else {
            return;
        };
        let last = self.v.world.seen().calls.last().cloned();
        let (merged, _) = self.model.job.clone().unwrap();
        let (committed, status) = self.v.merge().commit(done).unwrap();
        assert_eq!(status, self.v.merge().status());
        match (&committed, last) {
            (Committed::Dropped { reason }, _) => {
                self.model.dropped.insert(merged);
                if reason == "not the file" {
                    self.model.differed += 1;
                }
                if reason == "a point" {
                    self.model.register_refused.insert(merged);
                }
            }
            (Committed::Cleared { refused: Some(_) }, _) => {
                self.model.clear_refused.insert(merged);
            }
            (
                Committed::Advanced,
                Some(Call::Upload {
                    merged: uploaded, ..
                }),
            ) => {
                self.model.uploaded.insert(uploaded);
            }
            (Committed::Discarded, Some(Call::Register { .. })) => {
                if self.v.world.seen().refused_last {
                    self.model.register_refused.insert(merged);
                }
                self.model.late += 1;
            }
            (Committed::Discarded, _) => self.model.late += 1,
            _ => {}
        }
    }

    fn cut(&mut self, told: bool) {
        if self.v.list.len() < 2 || matches!(self.v.merge().job(), Some((Stage::Offered, _))) {
            return;
        }
        let at = self.random.below(self.v.list.len() as u64) as usize;
        // A rollback removes the newest layers; other cuts take one layer.
        let removed: Vec<ListLayer> = if self.random.one_in(3) {
            vec![self.v.list.remove(at)]
        } else {
            self.v
                .list
                .split_off(at.max(self.v.list.len().saturating_sub(4)))
        };
        let removed: Vec<Uuid> = removed.iter().map(|l| l.id).collect();
        if !told {
            // Found by a new process, or by the next decide if no act is out.
            if self.act.is_none() && self.done.is_none() && self.random.one_in(2) {
                self.decide();
            } else {
                self.restart();
            }
            return;
        }
        if let Some((merged, run)) = &self.model.job
            && run.iter().any(|id| removed.contains(id))
        {
            self.model.dropped.insert(*merged);
        }
        self.v.merge().list_cut(&removed).unwrap();
    }

    fn drop_job(&mut self) {
        let offered = matches!(self.v.merge().job(), Some((Stage::Offered, _)));
        match self.v.merge().drop_job() {
            Ok(_) => {
                if let Some((merged, _)) = &self.model.job {
                    self.model.dropped.insert(*merged);
                }
            }
            Err(Error::DropWhileOffered) => assert!(offered),
            Err(error) => panic!("{error}"),
        }
    }

    fn seal(&mut self, may_refuse: bool) {
        let ends = self.model.job.as_ref().is_some_and(|(_, run)| {
            let newest = self.v.list.iter().rev().take(run.len()).rev();
            newest.map(|layer| &layer.id).eq(run)
        });
        let ready = self.v.merge().status() == Status::Ready && ends;
        let offer = self.v.ready_merge().unwrap();
        assert_eq!(ready, offer.is_some(), "status and offer differ");
        // The layer that this seal adds goes above the run. It ends a job, so
        // while there is one few seals add a layer.
        let adds = self.v.merge().job().is_none() || self.random.one_in(4);
        if adds && self.v.list.len() < 14 {
            self.push_layer();
        }
        let Some(offer) = offer else {
            return;
        };
        self.model.offered.insert(offer.merged);
        assert!(self.model.uploaded.contains(&offer.merged), "not stored");
        assert!(self.v.world.seen().stored.contains(&offer.merged));
        if may_refuse && self.random.one_in(6) {
            self.v.merge().refused(offer.merged).unwrap();
            self.model.offer_refused.insert(offer.merged);
        } else if may_refuse && self.random.one_in(5) {
            self.v.merge().not_taken(offer.merged).unwrap();
        } else if may_refuse && self.random.one_in(5) {
            // Stopped before the seal.
            self.restart();
        } else {
            self.v.swap_in(&offer.run, offer.merged);
            self.model.adopted.insert(offer.merged);
            if may_refuse && self.random.one_in(4) {
                self.restart();
            } else {
                self.v.merge().adopted(offer.merged).unwrap();
            }
        }
    }

    fn check(&mut self) {
        self.observe();
        let job = self.model.job.clone();
        let live = self.v.merge().job();
        assert_eq!(*self.watched.borrow(), self.v.merge().status(), "waiter");
        assert_eq!(
            self.v.merge().status() == Status::Ready,
            matches!(live, Some((Stage::Stored | Stage::Offered, _)))
        );
        assert_eq!(job.as_ref().map(|j| j.0), live.map(|j| j.1));
        let pinned = match (&job, live) {
            (Some((merged, run)), Some((stage, _))) => {
                assert_eq!(
                    stage == Stage::Dropping,
                    self.model.dropped.contains(merged)
                        || self.model.offer_refused.contains(merged),
                    "dropping"
                );
                if stage == Stage::Offered {
                    assert!(self.model.uploaded.contains(merged), "offered, not stored");
                }
                if stage == Stage::Dropping {
                    Vec::new()
                } else {
                    run.iter().copied().chain([*merged]).collect()
                }
            }
            _ => Vec::new(),
        };
        assert_eq!(self.v.merge().pinned_layers(), pinned);
        assert!(self.model.adopted.is_subset(&self.model.uploaded));
        // A list may name a merged file that was offered, so it stays.
        for merged in &self.model.offered {
            let name = merged_file_name(*merged);
            assert!(self.v.files().contains(&name), "{name} was removed");
        }
        // Another merged file is a layer or belongs to the job.
        let allowed: BTreeSet<String> = self
            .model
            .adopted
            .iter()
            .copied()
            .chain(self.model.offered.iter().copied())
            .chain(job.map(|j| j.0))
            .map(merged_file_name)
            .collect();
        for name in self.v.files() {
            assert!(
                !name.ends_with(".layer") || allowed.contains(&name),
                "{name} was left"
            );
        }
        for merged in self.v.world.clears() {
            assert!(self.model.register_given.contains(&merged), "no register");
            assert!(self.model.dropped.contains(&merged), "cleared, not dropped");
            assert!(
                !self.model.adopted.contains(&merged),
                "cleared an adopted layer"
            );
            assert!(!self.model.register_refused.contains(&merged), "no row");
        }
    }

    async fn event(&mut self) {
        match self.random.below(40) {
            // Most events take the job one move on.
            0..=23 if self.done.is_some() => self.commit(),
            0..=23 if self.act.is_some() => self.run().await,
            0..=24 => self.decide(),
            25..=29 => self.seal(true),
            30..=31 => self.restart(),
            32 => self.cut(true),
            33 => {
                let told = !self.random.one_in(4);
                self.cut(told);
            }
            34 if self.random.one_in(2) => self.drop_job(),
            _ => {
                // A file that differs at the upload ends the job, so it is rare.
                let fault = [
                    Fault::Fail,
                    Fault::Lose,
                    Fault::Refuse,
                    Fault::Mismatch,
                    Fault::Differs,
                ][self.random.below(5) as usize];
                self.v.world.fail_next(fault);
            }
        }
        self.check();
    }

    /// Lets every act settle with no more faults, then checks the end.
    async fn finish(&mut self) {
        self.v.world.seen().faults.clear();
        for _ in 0..200 {
            self.run().await;
            self.commit();
            self.check();
            self.decide();
            self.check();
            if self.act.is_none() {
                self.seal(false);
                self.check();
                self.decide();
                if self.act.is_none() && self.v.merge().job().is_none() {
                    break;
                }
            }
        }
        assert_eq!(self.v.merge().job(), None, "the job does not end");
        let layers: BTreeSet<String> = self
            .model
            .adopted
            .union(&self.model.offered)
            .copied()
            .map(merged_file_name)
            .collect();
        assert_eq!(self.v.files(), layers);
        let cleared: BTreeSet<Uuid> = self.v.world.clears().into_iter().collect();
        for merged in &self.model.dropped {
            if self.model.register_given.contains(merged)
                && !self.model.register_refused.contains(merged)
                && !self.model.adopted.contains(merged)
            {
                assert!(cleared.contains(merged), "no clear for {merged}");
            }
        }
        // A row stays only for a layer, a refused adopt or a refused clear.
        for row in &self.v.world.seen().rows {
            assert!(
                self.model.adopted.contains(row)
                    || self.model.offer_refused.contains(row)
                    || self.model.clear_refused.contains(row),
                "a row is left for {row}"
            );
        }
    }
}

/// The walks of the seeds of one part.
async fn walks(part: u64) {
    let mut total = (0, 0, 0, 0, 0);
    for seed in part * WALKS_PER_PART..(part + 1) * WALKS_PER_PART {
        // Shown by the test harness only when the walk fails.
        println!("seed {seed}");
        let mut walk = Walk::new(seed);
        for _ in 0..EVENTS {
            walk.event().await;
        }
        total.2 += walk.model.late;
        total.3 += walk.v.world.clears().len();
        total.4 += walk.model.differed;
        total.0 += walk.model.adopted.len();
        total.1 += walk.model.dropped.len();
        walk.finish().await;
    }
    // The walks reach the cases they are for.
    println!("adopted, dropped, late, cleared, differed: {total:?}");
    assert!(
        total.0 > 10 && total.1 > 50 && total.2 > 10 && total.3 > 10 && total.4 > 2,
        "{total:?}"
    );
}

macro_rules! random_walks {
    ($($name:ident: $part:literal,)*) => {$(
        #[tokio::test]
        async fn $name() {
            walks($part).await;
        }
    )*};
}

random_walks! {
    random_walks_keep_the_rules_0: 0,
    random_walks_keep_the_rules_1: 1,
    random_walks_keep_the_rules_2: 2,
    random_walks_keep_the_rules_3: 3,
    random_walks_keep_the_rules_4: 4,
    random_walks_keep_the_rules_5: 5,
    random_walks_keep_the_rules_6: 6,
    random_walks_keep_the_rules_7: 7,
}
