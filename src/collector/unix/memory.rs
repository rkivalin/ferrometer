use procfs::Current;

use crate::collector::families::{
    Family, NODE_MEMORY_BUFFERS_BYTES, NODE_MEMORY_CACHED_BYTES, NODE_MEMORY_DIRTY_BYTES,
    NODE_MEMORY_MEMAVAILABLE_BYTES, NODE_MEMORY_MEMFREE_BYTES, NODE_MEMORY_MEMTOTAL_BYTES,
    NODE_MEMORY_SHMEM_BYTES, NODE_MEMORY_SRECLAIMABLE_BYTES, NODE_MEMORY_SUNRECLAIM_BYTES,
    NODE_MEMORY_SWAPCACHED_BYTES, NODE_MEMORY_SWAPFREE_BYTES, NODE_MEMORY_SWAPTOTAL_BYTES,
};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let info = procfs::Meminfo::current()
        .map_err(|e| crate::error::Error::Collector(format!("memory: {e}")))?;
    let mut metrics = Vec::new();

    let fields: &[(&Family, Option<u64>)] = &[
        (&NODE_MEMORY_MEMTOTAL_BYTES, Some(info.mem_total)),
        (&NODE_MEMORY_MEMFREE_BYTES, Some(info.mem_free)),
        (&NODE_MEMORY_MEMAVAILABLE_BYTES, info.mem_available),
        (&NODE_MEMORY_BUFFERS_BYTES, Some(info.buffers)),
        (&NODE_MEMORY_CACHED_BYTES, Some(info.cached)),
        (&NODE_MEMORY_DIRTY_BYTES, Some(info.dirty)),
        (&NODE_MEMORY_SWAPTOTAL_BYTES, Some(info.swap_total)),
        (&NODE_MEMORY_SWAPFREE_BYTES, Some(info.swap_free)),
        (&NODE_MEMORY_SWAPCACHED_BYTES, Some(info.swap_cached)),
        (&NODE_MEMORY_SHMEM_BYTES, info.shmem),
        (&NODE_MEMORY_SRECLAIMABLE_BYTES, info.s_reclaimable),
        (&NODE_MEMORY_SUNRECLAIM_BYTES, info.s_unreclaim),
    ];

    let labels = cache.intern(Labels::new());
    for &(family, value) in fields {
        if let Some(v) = value {
            // procfs::Meminfo already reports bytes — it converts the kB
            // suffixes in /proc/meminfo at parse time. Do not re-multiply.
            metrics.push(family.sample(v as f64, labels.clone()));
        }
    }

    Ok(metrics)
}
