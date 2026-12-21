use procfs::Current;

use crate::collector::families::{NODE_LOAD1, NODE_LOAD5, NODE_LOAD15};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

pub fn collect(cache: &mut LabelCache) -> Result<Vec<Metric>> {
    let load = procfs::LoadAverage::current()
        .map_err(|e| crate::error::Error::Collector(format!("loadavg: {e}")))?;
    let labels = cache.intern(Labels::new());

    Ok(vec![
        NODE_LOAD1.sample(load.one.into(), labels.clone()),
        NODE_LOAD5.sample(load.five.into(), labels.clone()),
        NODE_LOAD15.sample(load.fifteen.into(), labels),
    ])
}
