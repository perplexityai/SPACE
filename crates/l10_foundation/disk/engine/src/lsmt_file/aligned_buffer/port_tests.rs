//! Tests of `AlignedBuffer` that are added with the port. They are a child of the module because
//! one of them sets the private `range`; two of them use the allocator of this test binary.

use super::*;
use std::alloc::{GlobalAlloc, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

/// The layout whose allocations and releases are counted, on a thread that has set
/// `COUNTS_PROBE`. One test sets it, so the two counters belong to that test: an allocation of
/// this layout on any other thread of the test binary is not counted.
const PROBE_LEN: usize = 3 * 8192;
const PROBE_ALIGN: usize = 8192;

static PROBE_ALLOCATED: AtomicUsize = AtomicUsize::new(0);
static PROBE_RELEASED: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    /// Whether this thread counts the probe layout. The allocator reads it, so the read must
    /// not allocate: the value has a `const` start and no destructor, and with them the read is
    /// a plain load where the target has native thread-local storage, as Linux and macOS do.
    static COUNTS_PROBE: Cell<bool> = const { Cell::new(false) };
}

/// A second layout that no other test allocates. Memory of this layout that is not asked for
/// as zeroed comes filled with `DIRTY_BYTE`.
const DIRTY_LEN: usize = 5 * 8192;
const DIRTY_ALIGN: usize = 8192;
const DIRTY_BYTE: u8 = 0xA5;

/// The system allocator, with a count of the allocations and the releases of the probe layout
/// on a thread that counts, and with memory that is not zero for the dirty layout.
struct CountingAllocator;

/// Whether `layout` is the probe layout and this thread counts it. The flag is read for the
/// probe layout only. A thread whose thread-locals are gone does not count.
fn is_counted(layout: Layout) -> bool {
    layout.size() == PROBE_LEN
        && layout.align() == PROBE_ALIGN
        && COUNTS_PROBE.try_with(Cell::get).unwrap_or(false)
}

fn is_dirty(layout: Layout) -> bool {
    layout.size() == DIRTY_LEN && layout.align() == DIRTY_ALIGN
}

// SAFETY: every call goes to `System` with the arguments it came with. The counters and the flag
// do not touch the memory, and `alloc` writes only inside the allocation that `System` gave it.
unsafe impl GlobalAlloc for CountingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        if is_counted(layout) {
            PROBE_ALLOCATED.fetch_add(1, Ordering::SeqCst);
        }
        // SAFETY: the caller keeps the contract of `GlobalAlloc::alloc`.
        let ptr = unsafe { System.alloc(layout) };
        if is_dirty(layout) && !ptr.is_null() {
            // SAFETY: `ptr` is the start of a new allocation of `layout.size()` bytes.
            unsafe { ptr.write_bytes(DIRTY_BYTE, layout.size()) };
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        if is_counted(layout) {
            PROBE_ALLOCATED.fetch_add(1, Ordering::SeqCst);
        }
        // SAFETY: the caller keeps the contract of `GlobalAlloc::alloc_zeroed`.
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        if is_counted(layout) {
            PROBE_RELEASED.fetch_add(1, Ordering::SeqCst);
        }
        // SAFETY: the caller keeps the contract of `GlobalAlloc::dealloc`.
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static ALLOCATOR: CountingAllocator = CountingAllocator;

fn probe_counts() -> (usize, usize) {
    (
        PROBE_ALLOCATED.load(Ordering::SeqCst),
        PROBE_RELEASED.load(Ordering::SeqCst),
    )
}

/// Allocates and releases the probe layout on a thread of its own, which does not count.
fn use_the_probe_layout_on_another_thread() {
    std::thread::spawn(|| drop(AlignedBuffer::new(PROBE_LEN, PROBE_ALIGN).unwrap()))
        .join()
        .unwrap();
}

/// A buffer that is dropped gives its allocation back once, with the layout it was allocated
/// with: whole, narrowed to a part, and when `into_sub_range` refuses the range and drops it.
/// The counts are those of this thread: the tests of this binary run as threads of one process,
/// and a thread that uses the same layout in the middle of the test does not move them.
#[test]
fn drop_releases_the_allocation_once_with_its_layout() {
    COUNTS_PROBE.set(true);
    let whole = AlignedBuffer::new(PROBE_LEN, PROBE_ALIGN).unwrap();
    assert_eq!(probe_counts(), (1, 0));
    use_the_probe_layout_on_another_thread();
    assert_eq!(probe_counts(), (1, 0));
    drop(whole);
    assert_eq!(probe_counts(), (1, 1));

    let part = AlignedBuffer::new(PROBE_LEN, PROBE_ALIGN)
        .unwrap()
        .into_sub_range(PROBE_ALIGN..PROBE_ALIGN + 8)
        .unwrap();
    assert_eq!(probe_counts(), (2, 1));
    drop(part);
    assert_eq!(probe_counts(), (2, 2));

    AlignedBuffer::new(PROBE_LEN, PROBE_ALIGN)
        .unwrap()
        .into_sub_range(0..PROBE_LEN + 1)
        .unwrap_err();
    assert_eq!(probe_counts(), (3, 3));
}

/// The bytes of a new buffer are zero, also where the allocator has memory that is not zero:
/// for the layout of this test, memory that is not asked for as zeroed comes filled with
/// `DIRTY_BYTE`.
#[test]
fn a_new_buffer_reads_as_zeros() {
    let buf = AlignedBuffer::new(DIRTY_LEN, DIRTY_ALIGN).unwrap();
    assert_eq!(buf.as_ref().len(), DIRTY_LEN);
    assert!(buf.as_ref().iter().all(|&b| b == 0));

    let part = buf.into_sub_range(DIRTY_ALIGN..DIRTY_ALIGN + 16).unwrap();
    assert_eq!(part.as_ref(), [0_u8; 16]);
}

#[test]
fn new_refuses_a_layout_that_cannot_be_allocated() {
    let zero = AlignedBuffer::new(0, 512).unwrap_err();
    assert_eq!(zero.kind(), ErrorKind::InvalidInput);
    assert_eq!(zero.to_string(), "zero sized AlignedBuffer");

    for (len, align) in [(512, 3), (512, 0), (usize::MAX, 512)] {
        let err = AlignedBuffer::new(len, align).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput, "{len} {align}");
        assert!(
            err.to_string()
                .starts_with("invalid Layout for AlignedBuffer: "),
            "{len} {align}: {err}"
        );
    }
}

#[test]
fn a_sub_range_may_end_at_the_end_of_the_allocation_and_not_past_it() {
    let buf = AlignedBuffer::new(1024, 512).unwrap();
    let tail = buf.into_sub_range(1023..1024).unwrap();
    assert_eq!(tail.len(), 1);

    let err = tail.into_sub_range(1023..1025).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::InvalidInput);
    assert_eq!(
        err.to_string(),
        "invalid subrange 1023..1025 for AlignedBuffer (size = 1024)"
    );
}

/// A sub-range is counted from the start of the allocation, not from the start of the range the
/// buffer already has, and a write through the buffer stays inside its range.
#[test]
fn a_sub_range_is_relative_to_the_allocation_and_bounds_the_writes() {
    let mut buf = AlignedBuffer::new(1024, 512).unwrap();
    buf.as_mut().fill(0x00);
    let mut middle = buf.into_sub_range(256..768).unwrap();
    middle.as_mut().fill(0xFF);
    assert_eq!(middle.as_mut().len(), 512);

    let whole = middle.into_sub_range(0..1024).unwrap();
    let bytes = whole.as_ref();
    assert!(bytes[..256].iter().all(|&b| b == 0x00));
    assert!(bytes[256..768].iter().all(|&b| b == 0xFF));
    assert!(bytes[768..].iter().all(|&b| b == 0x00));
}

/// No public call makes an empty range: `new` refuses a length of zero and `into_sub_range`
/// refuses an empty range. So the test sets the field.
#[test]
fn a_buffer_with_an_empty_range_is_empty() {
    let mut buf = AlignedBuffer::new(512, 512).unwrap();
    buf.range = 7..7;
    assert!(buf.is_empty());
    assert_eq!(buf.len(), 0);
    assert!(buf.as_ref().is_empty());
}

#[test]
fn debug_prints_the_visible_length_and_the_alignment() {
    let buf = AlignedBuffer::new(1024, 512)
        .unwrap()
        .into_sub_range(0..100)
        .unwrap();
    assert_eq!(format!("{buf:?}"), "AlignedBuffer { len: 100, align: 512 }");
}
