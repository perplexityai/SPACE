//! A volume with stand-ins for everything the merge calls. The stand-ins keep
//! what they did, can be told to fail, and repeat each effect when asked to.

use std::collections::{BTreeSet, VecDeque};
use std::fs;
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex, MutexGuard};

use tempfile::TempDir;
use uuid::Uuid;

use crate::{
    Act, BuildOutcome, BuildRequest, ClearRequest, Committed, Config, Decision, Error, Helper,
    HelperGate, JOB_FILE, LayerIds, ListLayer, RegisterOutcome, Registry, RegistryOutcome,
    RegistryRequest, Settings, Stage, TakeUp, UploadOutcome, UploadRequest, Uploader, VolumeMerge,
};

pub(super) const FENCE: u64 = 7;

/// What the stand-in helper gives as the digest of a merged layer.
pub(super) fn digest_of(merged: Uuid) -> String {
    format!("{:064x}", merged.as_u128())
}

/// The list version that the stand-in control plane answers for a merged
/// layer. A repeat of the register gets the same.
pub(super) fn version_of(merged: Uuid) -> u64 {
    u64::try_from(merged.as_u128()).unwrap() * 3
}

pub(super) fn id(n: u128) -> Uuid {
    Uuid::from_u128(n)
}

pub(super) fn layer(n: u128, size: u64, holds_point: bool) -> ListLayer {
    ListLayer {
        id: id(n),
        size,
        holds_point,
        mappings: 0,
        digest: Some(digest_of(id(n))),
        file: Some(format!("{n}.layer")),
        key: n.is_multiple_of(2).then(|| format!("key-{n}")),
        stands_for: Vec::new(),
    }
}

/// Six layers, of which the pick takes 2 to 5.
pub(super) fn six() -> Vec<ListLayer> {
    (1..=6).map(|n| layer(n, 10, n == 1)).collect()
}

pub(super) fn config() -> Config {
    Config {
        pick: Settings {
            start_above: 3,
            size_factor: 4,
            size_rule_off_from: 8,
            mappings: None,
        },
        max_tries: 3.try_into().unwrap(),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Fault {
    /// The call fails or cannot be reached, with no effect.
    Fail,
    /// The call takes effect, and the answer is lost.
    Lose,
    /// The control plane says no.
    Refuse,
    /// The helper finds a difference.
    Mismatch,
    /// The upload finds that the file differs from its size or digest.
    Differs,
    /// The register takes effect, and its answer has no list version.
    NoVersion,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Call {
    Build(BuildRequest),
    Register {
        volume: Uuid,
        fence: u64,
        run: Vec<Uuid>,
        merged: Uuid,
        size: u64,
    },
    Upload {
        volume: Uuid,
        merged: Uuid,
        size: u64,
        digest: String,
    },
    Clear {
        volume: Uuid,
        fence: u64,
        merged: Uuid,
    },
}

#[derive(Default)]
pub(super) struct Seen {
    pub(super) calls: Vec<Call>,
    /// Faults for the next calls, in order.
    pub(super) faults: VecDeque<Option<Fault>>,
    pub(super) twice: bool,
    pub(super) rows: BTreeSet<Uuid>,
    pub(super) stored: BTreeSet<Uuid>,
    /// Whether the last register was answered with a no.
    pub(super) refused_last: bool,
    next_id: u128,
}

#[derive(Default)]
pub(super) struct World(Mutex<Seen>);

impl World {
    pub(super) fn seen(&self) -> MutexGuard<'_, Seen> {
        self.0.lock().unwrap()
    }

    pub(super) fn fail_next(&self, fault: Fault) {
        self.seen().faults.push_back(Some(fault));
    }

    pub(super) fn clears(&self) -> Vec<Uuid> {
        self.seen()
            .calls
            .iter()
            .filter_map(|call| match call {
                Call::Clear { merged, .. } => Some(*merged),
                _ => None,
            })
            .collect()
    }

    /// Records the call and applies its effect unless a fault stops it.
    fn call(&self, call: Call, effect: impl Fn(&mut Seen)) -> Option<Fault> {
        let mut seen = self.seen();
        seen.calls.push(call);
        let fault = seen.faults.pop_front().flatten();
        if matches!(
            fault,
            None | Some(Fault::Lose | Fault::Mismatch | Fault::NoVersion)
        ) {
            effect(&mut seen);
            if seen.twice {
                effect(&mut seen);
            }
        }
        fault
    }
}

impl Helper for World {
    async fn build(&self, request: &BuildRequest) -> BuildOutcome {
        let path = request.directory.join(&request.file);
        let fault = self.call(Call::Build(request.clone()), |_| {
            fs::write(&path, b"merged").unwrap();
        });
        match fault {
            None => BuildOutcome::Built {
                size: request.run.iter().map(|layer| layer.size).sum(),
                digest: digest_of(request.merged),
            },
            Some(Fault::Mismatch) => BuildOutcome::Mismatch,
            Some(_) => {
                // A failed try may leave part of a file.
                fs::write(&path, b"part").unwrap();
                BuildOutcome::Failed {
                    reason: "helper failed".to_owned(),
                }
            }
        }
    }
}

impl Registry for World {
    async fn register(&self, request: RegistryRequest<'_>) -> RegisterOutcome {
        let merged = request.merged;
        let call = Call::Register {
            volume: request.volume,
            fence: request.fence,
            run: request.run.to_vec(),
            merged,
            size: request.size,
        };
        let fault = self.call(call, |seen| {
            seen.rows.insert(merged);
        });
        let mut seen = self.seen();
        // A row that is there already is never refused.
        seen.refused_last = fault == Some(Fault::Refuse) && !seen.rows.contains(&merged);
        let refused = seen.refused_last;
        drop(seen);
        match fault {
            _ if refused => RegisterOutcome::Refused {
                reason: "a point".to_owned(),
            },
            None | Some(Fault::Mismatch) => RegisterOutcome::Done {
                list_version: Some(version_of(merged)),
            },
            Some(Fault::NoVersion) => RegisterOutcome::Done { list_version: None },
            Some(_) => RegisterOutcome::Unreachable {
                reason: "no answer".to_owned(),
            },
        }
    }

    async fn clear(&self, request: ClearRequest<'_>) -> RegistryOutcome {
        let merged = request.merged;
        let call = Call::Clear {
            volume: request.volume,
            fence: request.fence,
            merged,
        };
        match self.call(call, |seen| {
            seen.rows.remove(&merged);
        }) {
            None | Some(Fault::Mismatch) => RegistryOutcome::Done,
            Some(Fault::Refuse) => RegistryOutcome::Refused {
                reason: "not yours".to_owned(),
            },
            Some(_) => RegistryOutcome::Unreachable {
                reason: "no answer".to_owned(),
            },
        }
    }
}

impl Uploader for World {
    async fn upload(&self, request: &UploadRequest) -> UploadOutcome {
        let merged = request.merged;
        assert!(request.path.exists(), "nothing to upload");
        let call = Call::Upload {
            volume: request.volume,
            merged,
            size: request.size,
            digest: request.digest.clone(),
        };
        match self.call(call, |seen| {
            seen.stored.insert(merged);
        }) {
            None | Some(Fault::Mismatch) => UploadOutcome::Stored {
                key: format!("stored/{merged}"),
            },
            Some(Fault::Differs) => UploadOutcome::Differs {
                reason: "not the file".to_owned(),
            },
            Some(_) => UploadOutcome::Unreachable {
                reason: "no answer".to_owned(),
            },
        }
    }
}

impl LayerIds for World {
    fn new_layer_id(&self) -> Uuid {
        let mut seen = self.seen();
        seen.next_id += 1;
        id(1_000_000 + seen.next_id)
    }
}

/// One volume: its directory, its list as the record has it, and its merge.
pub(super) struct Volume {
    pub(super) volume: Uuid,
    /// What the next take-up gets.
    pub(super) config: Config,
    pub(super) directory: TempDir,
    pub(super) list: Vec<ListLayer>,
    pub(super) gate: Arc<HelperGate>,
    pub(super) world: Arc<World>,
    merge: Option<VolumeMerge>,
}

impl Volume {
    pub(super) fn new(list: Vec<ListLayer>) -> Self {
        Self::with(
            list,
            HelperGate::new(NonZeroUsize::MIN),
            Arc::default(),
            900,
        )
    }

    pub(super) fn with(
        list: Vec<ListLayer>,
        gate: Arc<HelperGate>,
        world: Arc<World>,
        volume: u128,
    ) -> Self {
        let mut new = Self {
            volume: id(volume),
            config: config(),
            directory: tempfile::tempdir().unwrap(),
            list,
            gate,
            world,
            merge: None,
        };
        assert_eq!(new.restart().unwrap(), TakeUp::NoJob);
        new
    }

    /// Stops the process, then takes the volume up with a new object.
    pub(super) fn restart(&mut self) -> Result<TakeUp, Error> {
        self.take_up(false)
    }

    /// The same for a volume that the caller's record marks as moved.
    pub(super) fn restart_moved(&mut self) -> Result<TakeUp, Error> {
        self.take_up(true)
    }

    fn take_up(&mut self, moved: bool) -> Result<TakeUp, Error> {
        self.merge = None;
        let (merge, found, status) = VolumeMerge::take_up(
            self.volume,
            self.directory.path().to_owned(),
            self.config,
            Arc::clone(&self.gate),
            self.world.clone(),
            &self.list,
            moved,
        )?;
        assert_eq!(status, merge.status());
        self.merge = Some(merge);
        Ok(found)
    }

    pub(super) fn stop(&mut self) {
        self.merge = None;
    }

    pub(super) fn merge(&mut self) -> &mut VolumeMerge {
        self.merge.as_mut().unwrap()
    }

    pub(super) fn decide(&mut self) -> Option<Act> {
        match self.decision() {
            Decision::Act(act) => Some(act),
            _ => None,
        }
    }

    pub(super) fn decision(&mut self) -> Decision {
        let merge = self.merge.as_mut().expect("the volume is taken up");
        merge.decide(&self.list, FENCE).expect("decide")
    }

    pub(super) async fn run(&self, act: Act) -> crate::Done {
        act.run(&*self.world, &*self.world, &*self.world).await
    }

    /// One whole step: decide, act and commit.
    pub(super) async fn step(&mut self) -> Option<Committed> {
        let act = self.decide()?;
        let done = self.run(act).await;
        Some(self.merge().commit(done).unwrap().0)
    }

    /// Steps until there is nothing to run.
    pub(super) async fn drain(&mut self) {
        for _ in 0..20 {
            if self.step().await.is_none() {
                return;
            }
        }
        panic!("the job does not come to rest");
    }

    /// Steps until the job is at `stage`.
    pub(super) async fn to(&mut self, stage: Stage) {
        if self.merge().job().is_none() {
            // Plans the job with no place at the gate, so that no try is
            // used up.
            let held = self.gate.try_enter();
            drop(self.decide());
            drop(held);
        }
        while self.merge().job().unwrap().0 != stage {
            assert!(self.step().await.is_some(), "{stage:?} is not reached");
        }
    }

    /// Puts the offered layer in its run's place, as a seal does.
    pub(super) fn swap_in(&mut self, run: &[Uuid], merged: Uuid) {
        let first = self.list.iter().position(|l| l.id == run[0]).unwrap();
        let size = self.list[first..first + run.len()]
            .iter()
            .map(|l| l.size)
            .sum();
        let new = ListLayer {
            id: merged,
            size,
            holds_point: false,
            mappings: 0,
            digest: Some(digest_of(merged)),
            file: Some(crate::merged_file_name(merged)),
            key: Some(format!("stored/{merged}")),
            stands_for: Vec::new(),
        };
        self.list.splice(first..first + run.len(), [new]);
    }

    pub(super) fn job_file(&self) -> Option<serde_json::Value> {
        let bytes = fs::read(self.directory.path().join(JOB_FILE)).ok()?;
        Some(serde_json::from_slice(&bytes).unwrap())
    }

    /// The names in the volume's directory.
    pub(super) fn files(&self) -> BTreeSet<String> {
        fs::read_dir(self.directory.path())
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }
}
