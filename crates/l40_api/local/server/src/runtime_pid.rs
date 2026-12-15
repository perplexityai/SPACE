//! Diagnostic process identities for an acknowledged controller lease. Never
//! use these observations to authorize routing, signal a process or drive state.
use crate::LocalRuntime;

#[cfg(target_os = "macos")]
pub(super) use darwin::Worker;

#[cfg(target_os = "macos")]
mod darwin {
    use super::LocalRuntime;
    use std::{mem::MaybeUninit, sync::OnceLock};

    // A PID alone could name a different process by the next inventory request.
    #[derive(Clone, Copy, PartialEq, Eq)]
    struct Identity {
        pid: i32,
        born: (u64, u64),
    }

    fn inspect(pid: i32) -> Option<(Identity, libc::proc_bsdinfo)> {
        if pid <= 0 {
            return None;
        }
        let mut info = MaybeUninit::<libc::proc_bsdinfo>::uninit();
        let size = size_of::<libc::proc_bsdinfo>() as i32;
        // SAFETY: the buffer is correctly sized/aligned for PROC_PIDTBSDINFO.
        let n = unsafe {
            libc::proc_pidinfo(
                pid,
                libc::PROC_PIDTBSDINFO,
                0,
                info.as_mut_ptr().cast(),
                size,
            )
        };
        if n != size {
            return None;
        }
        // SAFETY: the successful full-size libproc call initialized the record.
        let info = unsafe { info.assume_init() };
        if info.pbi_pid != pid.cast_unsigned()
            || info.pbi_uid != nix::unistd::geteuid().as_raw()
            || info.pbi_status == libc::SZOMB
        {
            return None;
        }
        Some((
            Identity {
                pid,
                born: (info.pbi_start_tvsec, info.pbi_start_tvusec),
            },
            info,
        ))
    }

    pub(crate) struct Worker {
        peer: Option<Identity>,
        vm: OnceLock<Identity>,
    }
    impl Worker {
        pub(crate) fn from_peer(pid: Option<i32>) -> Self {
            Self {
                peer: pid.and_then(inspect).map(|(id, _)| id),
                vm: OnceLock::new(),
            }
        }
        pub(crate) fn host_pid(&self) -> Option<u32> {
            let peer = self.peer?;
            (inspect(peer.pid)?.0 == peer).then_some(peer.pid.cast_unsigned())
        }
        pub(crate) fn gateway_child(&self, pid: u32) -> bool {
            let Some(parent) = self.host_pid() else {
                return false;
            };
            i32::try_from(pid)
                .ok()
                .and_then(inspect)
                .is_some_and(|(_, info)| {
                    info.pbi_ppid == parent
                        && info
                            .pbi_name
                            .map(i8::cast_unsigned)
                            .split(|&b| b == 0)
                            .next()
                            == Some(&b"space-netgtw-svc"[..])
                })
        }
        pub(crate) fn runtime_pid(&self, runtime: LocalRuntime) -> Option<u32> {
            let peer = self.peer?;
            if inspect(peer.pid)?.0 != peer {
                return None;
            }
            if runtime == LocalRuntime::Seatbelt {
                return Some(peer.pid.cast_unsigned());
            }
            // Start from the authenticated wrapper. Its gateway is a replaceable
            // sibling, never the VM identity, even when it is the only live child.
            let vm =
                match self.vm.get() {
                    Some(vm) => *vm,
                    None => {
                        let mut children = [0i32; 4];
                        // SAFETY: children is a writable pid_t array of the given byte size.
                        let n = unsafe {
                            libc::proc_listchildpids(
                                peer.pid,
                                children.as_mut_ptr().cast(),
                                size_of_val(&children) as i32,
                            )
                        };
                        let candidates = children.get(..usize::try_from(n).ok()?)?;
                        let mut vms = candidates.iter().filter_map(|pid| inspect(*pid)).filter(
                            |(_, info)| {
                                let name = info.pbi_name.map(i8::cast_unsigned);
                                info.pbi_ppid == peer.pid.cast_unsigned()
                                    && name.split(|&c| c == 0).next()
                                        == Some(&b"space-libkrun-vm"[..])
                            },
                        );
                        let (child, _) = vms.next()?;
                        if vms.next().is_some() {
                            return None;
                        }
                        *self.vm.get_or_init(|| child)
                    }
                };
            let (current, info) = inspect(vm.pid)?;
            (current == vm && info.pbi_ppid == peer.pid.cast_unsigned())
                .then_some(vm.pid.cast_unsigned())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::process::{Command, Stdio};

        #[test]
        fn missing_exited_or_reused_pid_is_not_reported() {
            let mut child = Command::new("/bin/cat")
                .stdin(Stdio::piped())
                .spawn()
                .unwrap();
            let pid = child.id();
            let mut worker = Worker::from_peer(Some(pid as i32));
            assert_eq!(worker.runtime_pid(LocalRuntime::Seatbelt), Some(pid));
            assert_eq!(worker.runtime_pid(LocalRuntime::Libkrun), None);
            // Model PID reuse: the number still exists but the birth stamp differs.
            let original = worker.peer.unwrap();
            worker.peer = Some(Identity {
                born: (0, 0),
                ..original
            });
            assert_eq!(worker.runtime_pid(LocalRuntime::Seatbelt), None);
            worker.peer = Some(original);
            drop(child.stdin.take());
            child.wait().unwrap();
            assert_eq!(worker.runtime_pid(LocalRuntime::Seatbelt), None);
            assert_eq!(
                Worker::from_peer(None).runtime_pid(LocalRuntime::Seatbelt),
                None
            );
        }
    }
}

#[cfg(not(target_os = "macos"))]
pub(super) struct Worker;
#[cfg(not(target_os = "macos"))]
impl Worker {
    pub(super) fn host_pid(&self) -> Option<u32> {
        None
    }
    pub(super) fn gateway_child(&self, _: u32) -> bool {
        false
    }
    pub(super) fn from_peer(_: Option<i32>) -> Self {
        Self
    }
    pub(super) fn runtime_pid(&self, _: LocalRuntime) -> Option<u32> {
        None
    }
}
