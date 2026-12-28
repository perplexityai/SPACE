//! A control port for the tests. It answers each command from a script and
//! does the kernel's part of a command: it writes the scripted bytes to the
//! payload of the command.
//!
//! The port holds each command, with its payload, from the call of `submit`
//! until `complete`, which takes the oldest one that it holds. A reply that
//! is not marked `later` completes its own command inside `submit`.

use std::any::Any;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

use super::port::Held;
use super::{CtrlPort, EndCommand, Payload, PortError};

/// The header of a control command, read from the command bytes at the
/// offsets of `struct ublksrv_ctrl_cmd` in `include/uapi/linux/ublk_cmd.h`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct Header {
    pub(crate) dev_id: u32,
    pub(crate) queue_id: u16,
    pub(crate) len: u16,
    pub(crate) addr: u64,
    pub(crate) data: u64,
    pub(crate) dev_path_len: u16,
    pub(crate) pad: u16,
    pub(crate) reserved: u32,
}

impl Header {
    pub(crate) fn parse(cmd: &[u8; 80]) -> Self {
        Self {
            dev_id: u32::from_ne_bytes(cmd[0..4].try_into().unwrap()),
            queue_id: u16::from_ne_bytes(cmd[4..6].try_into().unwrap()),
            len: u16::from_ne_bytes(cmd[6..8].try_into().unwrap()),
            addr: u64::from_ne_bytes(cmd[8..16].try_into().unwrap()),
            data: u64::from_ne_bytes(cmd[16..24].try_into().unwrap()),
            dev_path_len: u16::from_ne_bytes(cmd[24..26].try_into().unwrap()),
            pad: u16::from_ne_bytes(cmd[26..28].try_into().unwrap()),
            reserved: u32::from_ne_bytes(cmd[28..32].try_into().unwrap()),
        }
    }
}

/// One command as the port got it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Sent {
    pub(crate) op: u32,
    pub(crate) header: Header,
    /// The 48 bytes after the header.
    pub(crate) tail: [u8; 48],
    /// The bytes of the payload at the call of `submit`: what the kernel
    /// reads.
    pub(crate) payload: Vec<u8>,
}

/// What becomes of one command.
enum Outcome {
    /// It completes with this result.
    Completes(i32),
    /// It does not reach the kernel.
    NotSent(io::Error),
    /// It reaches the kernel, and its completion does not come back.
    Lost,
}

/// The answer to one command.
pub(crate) struct Reply {
    outcome: Outcome,
    kernel_writes: Vec<u8>,
    later: bool,
}

impl Reply {
    /// The command completes with `res`, and the kernel writes nothing.
    pub(crate) fn completes(res: i32) -> Self {
        Self {
            outcome: Outcome::Completes(res),
            kernel_writes: Vec::new(),
            later: false,
        }
    }

    /// The command completes with 0 after the kernel wrote `bytes` to the
    /// payload.
    pub(crate) fn writes(bytes: &[u8]) -> Self {
        Self {
            kernel_writes: bytes.to_vec(),
            ..Self::completes(0)
        }
    }

    /// The command completes with `res` and not with 0.
    pub(crate) fn and_completes(self, res: i32) -> Self {
        Self {
            outcome: Outcome::Completes(res),
            ..self
        }
    }

    /// The command does not reach the kernel.
    pub(crate) fn not_sent(error: io::Error) -> Self {
        Self {
            outcome: Outcome::NotSent(error),
            ..Self::completes(0)
        }
    }

    /// The completion of the command does not come back: `complete` drops it,
    /// and the port keeps the payload.
    pub(crate) fn and_is_lost(self) -> Self {
        Self {
            outcome: Outcome::Lost,
            ..self
        }
    }

    /// The command stays in flight until the test calls `complete`.
    pub(crate) fn later(self) -> Self {
        Self {
            later: true,
            ..self
        }
    }
}

/// A payload that the port owns. A drop with the payload still inside frees
/// the payload, and is counted.
struct Owned {
    payload: Option<Box<dyn Any + Send>>,
    freed: Arc<AtomicUsize>,
}

impl Drop for Owned {
    fn drop(&mut self) {
        if self.payload.is_some() {
            self.freed.fetch_add(1, Ordering::SeqCst);
        }
    }
}

/// A command in flight: the port sent it and did not complete it yet.
struct Slot {
    header: Header,
    owned: Owned,
    reply: Reply,
    done: oneshot::Sender<io::Result<(i32, Owned)>>,
}

pub(crate) struct ScriptedCtrlPort {
    script: Mutex<VecDeque<Reply>>,
    sent: Mutex<Vec<Sent>>,
    in_flight: Mutex<VecDeque<Slot>>,
    /// The payloads of the commands whose completion was lost.
    lost: Mutex<Vec<Owned>>,
    freed: Arc<AtomicUsize>,
    /// Runs inside each `submit`, with the command number.
    on_submit: Mutex<Option<SubmitHook>>,
    /// Answers each command in place of the script.
    answerer: Mutex<Option<Answerer>>,
    /// The commands whose end was asked for.
    ends: Arc<AtomicUsize>,
}

type SubmitHook = Box<dyn Fn(u32) + Send>;
type Answerer = Box<dyn Fn(&Sent) -> Reply + Send>;

impl ScriptedCtrlPort {
    pub(crate) fn new(script: impl IntoIterator<Item = Reply>) -> Self {
        Self {
            script: Mutex::new(script.into_iter().collect()),
            sent: Mutex::new(Vec::new()),
            in_flight: Mutex::new(VecDeque::new()),
            lost: Mutex::new(Vec::new()),
            freed: Arc::new(AtomicUsize::new(0)),
            on_submit: Mutex::new(None),
            answerer: Mutex::new(None),
            ends: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// The commands so far. Panics when a scripted reply is left: each test
    /// scripts exactly the commands that it expects.
    pub(crate) fn sent(&self) -> Vec<Sent> {
        assert_eq!(self.script.lock().unwrap().len(), 0, "replies left");
        self.sent.lock().unwrap().clone()
    }

    /// The commands so far, with replies still in the script.
    pub(crate) fn so_far(&self) -> Vec<Sent> {
        self.sent.lock().unwrap().clone()
    }

    /// Makes `hook` run inside each `submit` from now on.
    pub(crate) fn on_submit(&self, hook: impl Fn(u32) + Send + 'static) {
        *self.on_submit.lock().unwrap() = Some(Box::new(hook));
    }

    /// The number of commands that the port holds.
    pub(crate) fn in_flight(&self) -> usize {
        self.in_flight.lock().unwrap().len()
    }

    /// The number of payloads that the port holds for a lost completion.
    pub(crate) fn lost(&self) -> usize {
        self.lost.lock().unwrap().len()
    }

    /// The number of payloads that the port freed. A payload that went back
    /// to its future is not one of them.
    pub(crate) fn freed(&self) -> usize {
        self.freed.load(Ordering::SeqCst)
    }

    /// The kernel's part of the oldest command in flight: the scripted bytes
    /// are written to the payload that the port holds, and the command
    /// completes. The payload goes to the future of the command, or is freed
    /// when that future is gone. A command that is not sent has its payload
    /// freed; a lost completion leaves it with the port. Returns the bytes of
    /// the payload after the write.
    pub(crate) fn complete(&self) -> Vec<u8> {
        let slot = self.in_flight.lock().unwrap().pop_front();
        self.finish(slot.expect("a command in flight"))
    }

    fn finish(&self, slot: Slot) -> Vec<u8> {
        let Slot {
            header,
            mut owned,
            reply,
            done,
        } = slot;
        let payload = owned.payload.as_mut().expect("the port holds the payload");
        let size = size_of_val::<dyn Any + Send>(&**payload);
        let start = (&raw mut **payload).cast::<u8>();
        // A payload of size 0 has no memory: its address in the header is 0.
        let addr = if size == 0 { 0 } else { start as u64 };
        assert_eq!(
            (header.addr, usize::from(header.len)),
            (addr, size),
            "the header names the payload that the port holds"
        );
        assert!(reply.kernel_writes.len() <= size);
        // SAFETY: `start` is the address of the `size` bytes of the payload,
        // which `owned` holds. The assertion keeps the write inside them.
        // Every byte pattern is a value of a `Payload`.
        unsafe {
            std::ptr::copy_nonoverlapping(
                reply.kernel_writes.as_ptr(),
                start,
                reply.kernel_writes.len(),
            );
        }
        // SAFETY: `start` is the address of the `size` bytes of the payload,
        // which `owned` holds. A `Payload` has no padding, so each byte is
        // set.
        let after = unsafe { std::slice::from_raw_parts(start, size) }.to_vec();
        match reply.outcome {
            // The send fails when the future is gone. `owned` is dropped
            // then, and that frees the payload.
            Outcome::Completes(res) => drop(done.send(Ok((res, owned)))),
            Outcome::NotSent(error) => {
                drop(owned);
                drop(done.send(Err(error)));
            }
            // `done` is dropped without a call.
            Outcome::Lost => self.lost.lock().unwrap().push(owned),
        }
        after
    }
}

impl super::port::sealed::Sealed for ScriptedCtrlPort {}

impl ScriptedCtrlPort {
    fn give<T: Payload>(&self, op: u32, cmd: [u8; 80], payload: Box<T>) -> Held<T> {
        if let Some(hook) = &*self.on_submit.lock().unwrap() {
            hook(op);
        }
        let header = Header::parse(&cmd);
        let start = (&raw const *payload).cast::<u8>();
        // SAFETY: `start` is the address of the `size_of::<T>()` bytes of
        // the payload, which this call owns. A `Payload` has no padding, so
        // each byte is set.
        let read = unsafe { std::slice::from_raw_parts(start, size_of::<T>()) }.to_vec();
        let sent = Sent {
            op,
            header,
            tail: cmd[32..].try_into().unwrap(),
            payload: read,
        };
        let reply = match &*self.answerer.lock().unwrap() {
            Some(answerer) => answerer(&sent),
            None => {
                let reply = self.script.lock().unwrap().pop_front();
                reply.expect("the script holds a reply for each command")
            }
        };
        self.sent.lock().unwrap().push(sent);
        let later = reply.later;
        let (done, completion) = oneshot::channel();
        let slot = Slot {
            header,
            owned: Owned {
                payload: Some(payload),
                freed: Arc::clone(&self.freed),
            },
            reply,
            done,
        };
        if later {
            self.in_flight.lock().unwrap().push_back(slot);
        } else {
            self.finish(slot);
        }
        Box::pin(async move {
            let (res, mut owned) = match completion.await {
                Ok(result) => result.map_err(PortError::NotSent)?,
                Err(_dropped) => return Err(PortError::CompletionLost),
            };
            let payload = owned.payload.take().expect("a completion has the payload");
            Ok((
                res,
                payload
                    .downcast::<T>()
                    .expect("the payload of this command"),
            ))
        })
    }
}

impl CtrlPort for ScriptedCtrlPort {
    /// `complete` asserts what a caller promises: that the header names the
    /// payload.
    unsafe fn submit<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> impl Future<Output = Result<(i32, Box<T>), PortError>> + Send {
        self.give(op, cmd, payload)
    }

    unsafe fn submit_endable<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> (EndCommand, Held<T>) {
        let ends = Arc::clone(&self.ends);
        let end = EndCommand::new(move || {
            ends.fetch_add(1, Ordering::SeqCst);
        });
        (end, self.give(op, cmd, payload))
    }
}

// A port that the test keeps a share of, for a call that takes the port.
impl super::port::sealed::Sealed for Arc<ScriptedCtrlPort> {}

impl CtrlPort for Arc<ScriptedCtrlPort> {
    unsafe fn submit<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> impl Future<Output = Result<(i32, Box<T>), PortError>> + Send {
        // SAFETY: the promise of the caller is the one that the port needs.
        unsafe { ScriptedCtrlPort::submit(self, op, cmd, payload) }
    }

    unsafe fn submit_endable<T: Payload>(
        &self,
        op: u32,
        cmd: [u8; 80],
        payload: Box<T>,
    ) -> (EndCommand, Held<T>) {
        // SAFETY: the promise of the caller is the one that the port needs.
        unsafe { ScriptedCtrlPort::submit_endable(self, op, cmd, payload) }
    }
}
