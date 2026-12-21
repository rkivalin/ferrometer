pub mod shipper;
pub mod sink;
pub mod source;

/// The label that every log entry gets, with the value of `instance.name`.
pub const INSTANCE_LABEL: &str = "instance";
