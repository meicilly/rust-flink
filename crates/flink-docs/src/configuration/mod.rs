//! Configuration groups, typed example validation and source discovery.

pub mod config_options_doc_generator;
mod scanner;
mod standard;

pub use config_options_doc_generator::{
    ConfigOptionMeta, ConfigOptionSection, ConfigOptionType, ConfigOptionsDocGenerator,
};
pub use scanner::scan_config_keys;
