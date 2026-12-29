//! Bounded, local versions of the Flink streaming examples.
//!
//! Run a sample with `cargo run -p flink-examples --example word_count`.
//! The other targets are `count_product_sales_windowing`, `count_news_clicks`,
//! `join`, `fraud_detection` and `state_machine_example`.
//!
//! ```
//! use flink_examples::{RuntimeExecutionMode, WordCount, WORDS};
//! let batch = WordCount::run(WORDS, RuntimeExecutionMode::Batch)?;
//! let streaming = WordCount::run(WORDS, RuntimeExecutionMode::Streaming)?;
//! assert_eq!(batch.counts, streaming.counts);
//! # Ok::<(), flink_datastream::RhError>(())
//! ```

pub mod streaming;

pub use flink_datastream::RuntimeExecutionMode;
pub use streaming::examples::{
    cep::fraud_detection::{AccountAction, AccountEvent, FraudDetection},
    dsv2::{
        eventtime::count_news_clicks::{CountNewsClicks, NewsClicks, NewsEvent, NewsEventType},
        join::{Join, Order, Shipment, ShippedOrder},
        windowing::count_product_sales_windowing::{
            CountProductSalesWindowing, ProductOrder, ProductSales,
        },
        wordcount::word_count::WordCount,
    },
    statemachine::{
        dfa::state::State,
        event::{Alert, Event, EventType},
        state_machine_example::StateMachineExample,
    },
    wordcount::util::word_count_data::WORDS,
};
