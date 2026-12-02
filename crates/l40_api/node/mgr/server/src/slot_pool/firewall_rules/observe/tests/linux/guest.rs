//! A process that does, on command, what a launcher and its VMM do on the way
//! to a guest network: join a cgroup, enter a namespace, attach a tap, start a
//! thread elsewhere. It is forked from the multithreaded test harness, so the
//! child makes only raw system calls on memory prepared before the fork.

use std::fs::File;
use std::os::fd::{AsRawFd as _, OwnedFd, RawFd};
use std::path::{Path, PathBuf};

const ENTER: u8 = 1;
const ATTACH: u8 = 2;
const THREAD: u8 = 3;
const PRIVATE_THREAD: u8 = 4;
const RUN_VCPU: u8 = 5;
const OPEN_VHOST_NET: u8 = 6;
const STACK_BYTES: usize = 64 * 1024;
const THREADS: usize = 2;

pub(super) struct Guest {
    pid: libc::pid_t,
    commands: OwnedFd,
    acks: OwnedFd,
}

/// What a thread the guest starts needs, fixed in the child's memory.
#[repr(C)]
struct ThreadArgument {
    namespace: RawFd,
    acks: RawFd,
}

impl Guest {
    /// A guest that may later enter any of `namespaces`, by index.
    pub(super) fn spawn(namespaces: &[&File]) -> Self {
        Self::fork(namespaces, None)
    }

    /// [`Guest::spawn`], with exactly `pid`, which must be free. Choosing it
    /// through clone3 changes nothing another process sees.
    pub(super) fn spawn_as(namespaces: &[&File], pid: u32) -> Self {
        Self::fork(namespaces, Some(pid.cast_signed()))
    }

    fn fork(namespaces: &[&File], pid: Option<libc::pid_t>) -> Self {
        let namespaces: Vec<RawFd> = namespaces.iter().map(|file| file.as_raw_fd()).collect();
        let (command_read, commands) = nix::unistd::pipe().unwrap();
        let (acks, ack_write) = nix::unistd::pipe().unwrap();
        let mut stacks = vec![vec![0u8; STACK_BYTES]; THREADS];
        let mut arguments: Vec<ThreadArgument> = (0..THREADS)
            .map(|_| ThreadArgument {
                namespace: -1,
                acks: ack_write.as_raw_fd(),
            })
            .collect();
        let child = match pid {
            // SAFETY: the child runs only `serve`, which makes raw system
            // calls on memory allocated above and never returns.
            None => match unsafe { nix::unistd::fork() }.unwrap() {
                nix::unistd::ForkResult::Child => 0,
                nix::unistd::ForkResult::Parent { child } => child.as_raw(),
            },
            Some(pid) => clone_as(pid),
        };
        if child == 0 {
            serve(
                command_read.as_raw_fd(),
                ack_write.as_raw_fd(),
                &namespaces,
                &mut stacks,
                &mut arguments,
            )
        }
        Self {
            pid: child,
            commands,
            acks,
        }
    }

    pub(super) fn pid(&self) -> u32 {
        self.pid.cast_unsigned()
    }

    /// Where the census reports it.
    pub(super) fn entry(&self) -> PathBuf {
        format!("/proc/{}", self.pid).into()
    }

    /// Moves it into `cgroup`, as a launcher's `cgroup.procs` write does.
    pub(super) fn join(&self, cgroup: &Path) {
        std::fs::write(cgroup.join("cgroup.procs"), self.pid.to_string()).unwrap();
    }

    pub(super) fn enter(&self, namespace: u8) {
        self.run(ENTER, namespace);
    }

    /// Creates and attaches tap `guest{index}` in its current namespace.
    pub(super) fn attach(&self, index: u8) {
        self.run(ATTACH, index);
    }

    /// Starts a thread that enters `namespace` alone.
    pub(super) fn thread_in(&self, namespace: u8) {
        self.run(THREAD, namespace);
    }

    /// Starts a thread with a descriptor table of its own.
    pub(super) fn private_thread(&self) {
        self.run(PRIVATE_THREAD, 0);
    }

    /// Opens `/dev/vhost-net`, which can take over a tap's frames.
    pub(super) fn open_vhost_net(&self) {
        self.run(OPEN_VHOST_NET, 0);
    }

    /// Creates a KVM VM and runs its vCPU once, as a VMM does, which makes the
    /// kernel start its worker threads in this process.
    pub(super) fn run_vcpu(&self) {
        self.run(RUN_VCPU, 0);
    }

    fn run(&self, op: u8, argument: u8) {
        nix::unistd::write(&self.commands, &[op, argument]).unwrap();
        let mut errno = [0u8; 4];
        assert_eq!(nix::unistd::read(&self.acks, &mut errno).unwrap(), 4);
        assert_eq!(i32::from_ne_bytes(errno), 0, "guest step {op} failed");
    }
}

impl Drop for Guest {
    fn drop(&mut self) {
        let pid = nix::unistd::Pid::from_raw(self.pid);
        let _ = nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGKILL);
        let _ = nix::sys::wait::waitpid(pid, None);
    }
}

/// `struct clone_args` from `linux/sched.h`, up to `set_tid_size`.
#[repr(C)]
#[derive(Default)]
struct CloneArgs {
    flags: u64,
    pidfd: u64,
    child_tid: u64,
    parent_tid: u64,
    exit_signal: u64,
    stack: u64,
    stack_size: u64,
    tls: u64,
    set_tid: u64,
    set_tid_size: u64,
}

/// Forks, as `fork` does, with the child's PID set to `pid`: 0 in the child.
fn clone_as(pid: libc::pid_t) -> libc::pid_t {
    let tids = [pid];
    let arguments = CloneArgs {
        exit_signal: libc::SIGCHLD as u64,
        set_tid: tids.as_ptr() as u64,
        set_tid_size: 1,
        ..CloneArgs::default()
    };
    // SAFETY: with no flags clone3 forks as fork does; `arguments` and `tids`
    // outlive the call, and the child runs only `serve`.
    let child = unsafe {
        libc::syscall(
            libc::SYS_clone3,
            &raw const arguments,
            size_of::<CloneArgs>(),
        )
    };
    assert!(child >= 0, "clone3: {}", std::io::Error::last_os_error());
    libc::pid_t::try_from(child).unwrap()
}

fn serve(
    commands: RawFd,
    acks: RawFd,
    namespaces: &[RawFd],
    stacks: &mut [Vec<u8>],
    arguments: &mut [ThreadArgument],
) -> ! {
    // Ends with the thread that forked it, should the test die unreaped.
    // SAFETY: prctl takes a signal number.
    unsafe { libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) };
    let mut threads = 0;
    loop {
        let mut command = [0u8; 2];
        // SAFETY: reads into a local buffer of the length given.
        if unsafe { libc::read(commands, command.as_mut_ptr().cast(), 2) } != 2 {
            // SAFETY: ends the child without running the parent's destructors.
            unsafe { libc::_exit(0) }
        }
        let [op, argument] = command;
        let namespace = namespaces.get(usize::from(argument)).copied();
        let errno = match (op, namespace) {
            (ENTER, Some(namespace)) => enter(namespace),
            (ATTACH, _) => attach(argument),
            (RUN_VCPU, _) => run_vcpu(),
            (OPEN_VHOST_NET, _) => {
                // SAFETY: opens a path from a NUL-terminated literal.
                match unsafe { libc::open(c"/dev/vhost-net".as_ptr(), libc::O_RDWR) } {
                    ..0 => last_errno(),
                    _ => 0,
                }
            }
            (THREAD | PRIVATE_THREAD, _) if threads < THREADS => {
                let (Some(stack), Some(thread)) =
                    (stacks.get_mut(threads), arguments.get_mut(threads))
                else {
                    break_child()
                };
                threads += 1;
                thread.namespace = namespace.unwrap_or(-1);
                match spawn_thread(op == THREAD, stack, thread) {
                    // The thread acknowledges once it has done its step.
                    0 => continue,
                    errno => errno,
                }
            }
            _ => libc::EINVAL,
        };
        ack(acks, errno);
    }
}

fn break_child() -> ! {
    // SAFETY: ends the child without running the parent's destructors.
    unsafe { libc::_exit(1) }
}

fn ack(acks: RawFd, errno: i32) {
    let errno = errno.to_ne_bytes();
    // SAFETY: writes a local buffer of the length given.
    unsafe { libc::write(acks, errno.as_ptr().cast(), errno.len()) };
}

fn last_errno() -> i32 {
    std::io::Error::last_os_error()
        .raw_os_error()
        .unwrap_or(libc::EIO)
}

fn enter(namespace: RawFd) -> i32 {
    // SAFETY: setns takes a descriptor and a flag.
    match unsafe { libc::setns(namespace, libc::CLONE_NEWNET) } {
        0 => 0,
        _ => last_errno(),
    }
}

fn attach(index: u8) -> i32 {
    // struct ifreq: the name, then the flags, padded to 40 bytes.
    let mut request = [0u8; 40];
    let name = [b'g', b'u', b'e', b's', b't', b'0' + index % 10];
    request[..name.len()].copy_from_slice(&name);
    let flags = (libc::IFF_TAP | libc::IFF_NO_PI) as libc::c_short;
    request[16..18].copy_from_slice(&flags.to_ne_bytes());
    // SAFETY: opens a path from a NUL-terminated literal.
    let tun = unsafe { libc::open(c"/dev/net/tun".as_ptr(), libc::O_RDWR) };
    if tun < 0 {
        return last_errno();
    }
    // SAFETY: TUNSETIFF reads and writes an ifreq-sized buffer; the descriptor
    // stays open for the guest's life, as a VMM's does.
    match unsafe { libc::ioctl(tun, libc::TUNSETIFF as _, request.as_mut_ptr()) } {
        0 => 0,
        _ => last_errno(),
    }
}

fn run_vcpu() -> i32 {
    const KVM_CREATE_VM: libc::c_ulong = 0xae01;
    const KVM_CREATE_VCPU: libc::c_ulong = 0xae41;
    const KVM_RUN: libc::c_ulong = 0xae80;
    // SAFETY: opens a path from a NUL-terminated literal.
    let kvm = unsafe { libc::open(c"/dev/kvm".as_ptr(), libc::O_RDWR) };
    if kvm < 0 {
        return last_errno();
    }
    // SAFETY: KVM_CREATE_VM takes a machine type and returns a descriptor.
    let vm = unsafe { libc::ioctl(kvm, KVM_CREATE_VM as _, 0) };
    if vm < 0 {
        return last_errno();
    }
    // SAFETY: KVM_CREATE_VCPU takes a vCPU index and returns a descriptor.
    let vcpu = unsafe { libc::ioctl(vm, KVM_CREATE_VCPU as _, 0) };
    if vcpu < 0 {
        return last_errno();
    }
    // With no memory the vCPU exits at once; the run, not its outcome, is
    // what starts the workers.
    // SAFETY: KVM_RUN takes no argument.
    unsafe { libc::ioctl(vcpu, KVM_RUN as _, 0) };
    0
}

fn spawn_thread(own_namespace: bool, stack: &mut [u8], argument: &mut ThreadArgument) -> i32 {
    let shared = libc::CLONE_VM | libc::CLONE_FS | libc::CLONE_SIGHAND | libc::CLONE_THREAD;
    let (flags, entry): (_, extern "C" fn(*mut libc::c_void) -> libc::c_int) = if own_namespace {
        (shared | libc::CLONE_FILES, thread_in_namespace)
    } else {
        (shared, thread_with_own_descriptors)
    };
    let top = stack.as_mut_ptr_range().end as usize & !15;
    // SAFETY: the thread runs on its own stack, which the child never frees,
    // and makes only raw system calls through `argument`, which outlives it.
    // It shares the leader's thread-local errno, which the leader, blocked
    // reading its next command, doesn't read meanwhile.
    let thread = unsafe {
        libc::clone(
            entry,
            top as *mut libc::c_void,
            flags,
            std::ptr::from_mut(argument).cast(),
        )
    };
    if thread < 0 { last_errno() } else { 0 }
}

extern "C" fn thread_in_namespace(argument: *mut libc::c_void) -> libc::c_int {
    // SAFETY: `spawn_thread` passes a live `ThreadArgument`.
    let argument = unsafe { &*argument.cast::<ThreadArgument>() };
    ack(argument.acks, enter(argument.namespace));
    park()
}

extern "C" fn thread_with_own_descriptors(argument: *mut libc::c_void) -> libc::c_int {
    // SAFETY: `spawn_thread` passes a live `ThreadArgument`.
    let argument = unsafe { &*argument.cast::<ThreadArgument>() };
    ack(argument.acks, 0);
    park()
}

fn park() -> ! {
    loop {
        // SAFETY: waits for a signal; the guest ends only by SIGKILL.
        unsafe { libc::pause() };
    }
}
