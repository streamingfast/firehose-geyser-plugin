//! Memory for the account cache tables.
//!
//! The tables are the plugin's largest allocations, tens of gigabytes that live as long as the
//! validator and are read at random. Through the allocator they land in arenas advised for
//! transparent huge pages and reused after `MADV_FREE`, which exposes them to the Linux
//! lazy-free data loss fixed by CVE-2026-97945: a rewritten huge page lost its dirty bit on a
//! page table change (NUMA balancing, for one) and was freed as if untouched, so the table read
//! back zeros where entries used to be. Mapping the tables straight from the kernel, with huge
//! pages refused, keeps them out of both the arenas and the huge page code paths.
//!
//! The source of the memory is picked at plugin load from the config
//! (`account_cache_huge_pages`), so the exposure can be kept on purpose, for testing.

use std::alloc::Layout;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};

use allocator_api2::alloc::{AllocError, Allocator, Global};

/// Allocations at least this large are mapped directly; smaller ones, like the tables of a
/// shard with a handful of entries in tests, come from the global allocator.
const MAP_THRESHOLD: usize = 1 << 20;

/// Where the account cache tables take their memory from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TableMemory {
    /// Anonymous mappings with transparent huge pages refused, outside the allocator.
    #[default]
    Mapped,
    /// The global allocator, where the tables may land on transparent huge pages. This is how
    /// the tables were allocated before `TableAlloc`, kept to reproduce the exposure on purpose.
    Allocator,
}

/// `true` once the config asked for `TableMemory::Allocator`.
static USE_ALLOCATOR: AtomicBool = AtomicBool::new(false);

/// Sets the memory source the tables created from now on use. Called at plugin load, before
/// the account cache exists; tables already created keep theirs.
pub fn set_default_memory(memory: TableMemory) {
    USE_ALLOCATOR.store(memory == TableMemory::Allocator, Ordering::Relaxed);
}

/// The memory source set by `set_default_memory`, `TableMemory::Mapped` until then.
pub fn default_memory() -> TableMemory {
    if USE_ALLOCATOR.load(Ordering::Relaxed) {
        TableMemory::Allocator
    } else {
        TableMemory::Mapped
    }
}

/// Allocator of the account cache tables. With `TableMemory::Mapped`, large allocations are
/// anonymous mappings with transparent huge pages refused and small ones come from the global
/// allocator; with `TableMemory::Allocator`, everything comes from the global allocator.
///
/// Each table carries its own copy, so a table frees its memory the way it allocated it even
/// if the default changes meanwhile.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableAlloc {
    memory: TableMemory,
}

impl Default for TableAlloc {
    /// The allocator for the memory source currently configured.
    fn default() -> Self {
        Self::new(default_memory())
    }
}

impl TableAlloc {
    pub fn new(memory: TableMemory) -> Self {
        Self { memory }
    }

    /// Whether `layout` is accepted for a mapping; anything else goes to the global allocator.
    fn accepts(&self, layout: &Layout) -> bool {
        self.memory == TableMemory::Mapped
            && mapping::SUPPORTED
            && layout.size() >= MAP_THRESHOLD
            && layout.align() <= mapping::PAGE
    }

    /// Bytes a mapping takes for `layout`: whole pages.
    fn mapped_len(layout: &Layout) -> usize {
        layout.size().next_multiple_of(mapping::PAGE)
    }
}

// SAFETY: every pointer handed out stays valid until `deallocate` receives it with the same
// layout, and mappings and global allocations are told apart by the layout and the memory
// source alone, which copies of the allocator share.
unsafe impl Allocator for TableAlloc {
    fn allocate(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if self.accepts(&layout) {
            // A fresh mapping is zeroed by the kernel, which `allocate` may return as well.
            mapping::map(Self::mapped_len(&layout), layout.size())
        } else {
            Global.allocate(layout)
        }
    }

    fn allocate_zeroed(&self, layout: Layout) -> Result<NonNull<[u8]>, AllocError> {
        if self.accepts(&layout) {
            mapping::map(Self::mapped_len(&layout), layout.size())
        } else {
            Global.allocate_zeroed(layout)
        }
    }

    unsafe fn deallocate(&self, ptr: NonNull<u8>, layout: Layout) {
        if self.accepts(&layout) {
            // SAFETY: `allocate` mapped `mapped_len(layout)` bytes at `ptr` for this layout.
            unsafe { mapping::unmap(ptr, Self::mapped_len(&layout)) }
        } else {
            // SAFETY: the caller's guarantees carry over, and the layout did not map.
            unsafe { Global.deallocate(ptr, layout) }
        }
    }
}

#[cfg(target_os = "linux")]
mod mapping {
    use std::ptr::{self, NonNull};
    use std::sync::Once;

    use allocator_api2::alloc::AllocError;

    pub const SUPPORTED: bool = true;
    /// The smallest page size Linux uses on the platforms the plugin builds for.
    pub const PAGE: usize = 4096;

    /// Maps `len` zeroed bytes with transparent huge pages refused and returns the first `size`
    /// of them.
    ///
    /// Refusing huge pages costs TLB reach: a lookup into a table of tens of GB misses the TLB
    /// either way, and a miss walks one more page table level with 4 KiB pages. On a damaged
    /// reader only 2 of 10 table regions had huge pages at all (the kernel grants them when it
    /// has contiguous memory, which it rarely does for a long-running validator), so most
    /// lookups already paid that. In exchange the kernel keeps khugepaged, huge page splits and
    /// compaction off these ranges, the tables take 4 KiB pages at startup (millions of small
    /// faults instead of thousands of 2 MiB ones, a few seconds once), and page tables for the
    /// tables cost about 2 MB per GB of table. Memory use is otherwise the same.
    pub fn map(len: usize, size: usize) -> Result<NonNull<[u8]>, AllocError> {
        // SAFETY: an anonymous private mapping has no preconditions.
        let ptr = unsafe {
            libc::mmap(
                ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(AllocError);
        }
        let ptr = NonNull::new(ptr.cast::<u8>()).ok_or(AllocError)?;
        // SAFETY: the range was just mapped and nothing uses it yet.
        if unsafe { libc::madvise(ptr.as_ptr().cast(), len, libc::MADV_NOHUGEPAGE) } != 0 {
            static WARN_ONCE: Once = Once::new();
            let error = std::io::Error::last_os_error();
            WARN_ONCE.call_once(|| {
                log::warn!(
                    "account cache tables may use transparent huge pages: \
                     madvise(MADV_NOHUGEPAGE) failed: {error}"
                );
            });
        }
        crate::heap::record(len as isize);
        Ok(NonNull::slice_from_raw_parts(ptr, size))
    }

    /// # Safety
    ///
    /// `ptr` must come from [`map`] with the same `len`, and nothing may use the memory after.
    pub unsafe fn unmap(ptr: NonNull<u8>, len: usize) {
        // SAFETY: the caller passes a live mapping of `len` bytes.
        if unsafe { libc::munmap(ptr.as_ptr().cast(), len) } != 0 {
            log::warn!(
                "leaking {len} bytes of account cache table: munmap failed: {}",
                std::io::Error::last_os_error()
            );
            return;
        }
        crate::heap::record(-(len as isize));
    }
}

/// Off Linux (macOS development builds, for one) nothing is mapped: every table comes from the
/// global allocator, as before `TableAlloc`. The plugin only ships for Linux, where the
/// transparent huge page exposure exists; macOS has no equivalent of `MADV_NOHUGEPAGE`.
#[cfg(not(target_os = "linux"))]
mod mapping {
    use std::ptr::NonNull;

    use allocator_api2::alloc::AllocError;

    pub const SUPPORTED: bool = false;
    pub const PAGE: usize = 4096;

    pub fn map(_len: usize, _size: usize) -> Result<NonNull<[u8]>, AllocError> {
        unreachable!("only Linux maps the account cache tables")
    }

    pub unsafe fn unmap(_ptr: NonNull<u8>, _len: usize) {
        unreachable!("only Linux maps the account cache tables")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MAPPED: TableAlloc = TableAlloc {
        memory: TableMemory::Mapped,
    };

    #[test]
    fn test_small_allocations_use_the_global_allocator() {
        let layout = Layout::from_size_align(64, 16).unwrap();
        assert!(!MAPPED.accepts(&layout));
        let ptr = MAPPED.allocate(layout).unwrap();
        assert_eq!(ptr.len(), 64);
        // SAFETY: `ptr` was just allocated with `layout`.
        unsafe { MAPPED.deallocate(ptr.cast(), layout) };
    }

    #[test]
    fn test_allocator_memory_never_maps() {
        let alloc = TableAlloc::new(TableMemory::Allocator);
        let layout = Layout::from_size_align(4 * MAP_THRESHOLD, 16).unwrap();
        assert!(!alloc.accepts(&layout));
        let ptr = alloc.allocate_zeroed(layout).unwrap();
        assert_eq!(ptr.len(), layout.size());
        // SAFETY: `ptr` was just allocated with `layout`.
        unsafe { alloc.deallocate(ptr.cast(), layout) };
    }

    #[test]
    fn test_default_follows_the_configured_memory() {
        assert_eq!(TableAlloc::default(), MAPPED);
        set_default_memory(TableMemory::Allocator);
        assert_eq!(default_memory(), TableMemory::Allocator);
        assert_eq!(
            TableAlloc::default(),
            TableAlloc::new(TableMemory::Allocator)
        );
        set_default_memory(TableMemory::Mapped);
        assert_eq!(TableAlloc::default(), MAPPED);
    }

    #[test]
    fn test_large_allocations_are_zeroed_and_writable() {
        let size = 3 * MAP_THRESHOLD + 123;
        let layout = Layout::from_size_align(size, 16).unwrap();
        let ptr = MAPPED.allocate_zeroed(layout).unwrap();
        assert_eq!(ptr.len(), size);
        // SAFETY: the allocation holds `size` bytes and nothing else references it.
        let bytes = unsafe { std::slice::from_raw_parts_mut(ptr.as_ptr().cast::<u8>(), size) };
        assert!(bytes.iter().all(|&b| b == 0));
        bytes.fill(0xAB);
        assert!(bytes.iter().all(|&b| b == 0xAB));
        if mapping::SUPPORTED {
            assert!(MAPPED.accepts(&layout));
            assert_eq!(ptr.as_ptr().cast::<u8>() as usize % mapping::PAGE, 0);
        }
        // SAFETY: `ptr` was just allocated with `layout` and `bytes` is no longer used.
        unsafe { MAPPED.deallocate(ptr.cast(), layout) };
    }

    /// Other tests allocate and free concurrently, so the counter is checked against bounds no
    /// other test reaches rather than against a before/after difference. The mapping is never
    /// touched, so it costs address space only.
    #[test]
    #[cfg(target_os = "linux")]
    fn test_mappings_count_in_live_bytes() {
        let size = 1 << 30;
        let layout = Layout::from_size_align(size, 16).unwrap();
        let ptr = MAPPED.allocate(layout).unwrap();
        assert!(crate::heap::live_bytes() >= size);
        // SAFETY: `ptr` was just allocated with `layout` and nothing uses it.
        unsafe { MAPPED.deallocate(ptr.cast(), layout) };
        assert!(crate::heap::live_bytes() < size);
    }

    #[test]
    fn test_over_aligned_large_allocations_use_the_global_allocator() {
        let layout = Layout::from_size_align(2 * MAP_THRESHOLD, 2 * mapping::PAGE).unwrap();
        assert!(!MAPPED.accepts(&layout));
        let ptr = MAPPED.allocate(layout).unwrap();
        assert_eq!(ptr.as_ptr().cast::<u8>() as usize % (2 * mapping::PAGE), 0);
        // SAFETY: `ptr` was just allocated with `layout`.
        unsafe { MAPPED.deallocate(ptr.cast(), layout) };
    }
}
