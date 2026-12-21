use regex::Regex;

use crate::collector::families::{
    Family, NODE_NETWORK_RECEIVE_BYTES_TOTAL, NODE_NETWORK_RECEIVE_DROP_TOTAL,
    NODE_NETWORK_RECEIVE_ERRS_TOTAL, NODE_NETWORK_RECEIVE_FIFO_TOTAL,
    NODE_NETWORK_RECEIVE_FRAME_TOTAL, NODE_NETWORK_RECEIVE_PACKETS_TOTAL,
    NODE_NETWORK_TRANSMIT_BYTES_TOTAL, NODE_NETWORK_TRANSMIT_CARRIER_TOTAL,
    NODE_NETWORK_TRANSMIT_COLLS_TOTAL, NODE_NETWORK_TRANSMIT_DROP_TOTAL,
    NODE_NETWORK_TRANSMIT_ERRS_TOTAL, NODE_NETWORK_TRANSMIT_FIFO_TOTAL,
    NODE_NETWORK_TRANSMIT_PACKETS_TOTAL,
};
use crate::collector::label_cache::LabelCache;
use crate::error::Result;
use crate::signal::{Labels, Metric};

pub fn collect(cache: &mut LabelCache, filter: &Regex) -> Result<Vec<Metric>> {
    let devs = procfs::net::dev_status()
        .map_err(|e| crate::error::Error::Collector(format!("netdev: {e}")))?;
    let mut metrics = Vec::new();

    for (name, status) in &devs {
        if !filter.is_match(name) {
            continue;
        }

        let mut labels = Labels::new();
        labels.insert("device".into(), name.clone());
        let labels = cache.intern(labels);

        let counters: &[(&Family, u64)] = &[
            (&NODE_NETWORK_RECEIVE_BYTES_TOTAL, status.recv_bytes),
            (&NODE_NETWORK_RECEIVE_PACKETS_TOTAL, status.recv_packets),
            (&NODE_NETWORK_RECEIVE_ERRS_TOTAL, status.recv_errs),
            (&NODE_NETWORK_RECEIVE_DROP_TOTAL, status.recv_drop),
            (&NODE_NETWORK_RECEIVE_FIFO_TOTAL, status.recv_fifo),
            (&NODE_NETWORK_RECEIVE_FRAME_TOTAL, status.recv_frame),
            (&NODE_NETWORK_TRANSMIT_BYTES_TOTAL, status.sent_bytes),
            (&NODE_NETWORK_TRANSMIT_PACKETS_TOTAL, status.sent_packets),
            (&NODE_NETWORK_TRANSMIT_ERRS_TOTAL, status.sent_errs),
            (&NODE_NETWORK_TRANSMIT_DROP_TOTAL, status.sent_drop),
            (&NODE_NETWORK_TRANSMIT_FIFO_TOTAL, status.sent_fifo),
            (&NODE_NETWORK_TRANSMIT_COLLS_TOTAL, status.sent_colls),
            (&NODE_NETWORK_TRANSMIT_CARRIER_TOTAL, status.sent_carrier),
        ];

        for &(family, value) in counters {
            metrics.push(family.sample(value as f64, labels.clone()));
        }
    }

    Ok(metrics)
}
