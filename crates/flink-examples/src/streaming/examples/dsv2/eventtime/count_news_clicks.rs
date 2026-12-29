//! Count clicks during the first hour after each news item is published.
//! Allow ten seconds of disorder and emit one result when its event-time timer fires.

use super::super::{watermarked_source, HOUR_MS};
use flink_datastream::{
    Collector, DataStream, ExecutionEnvironment, ListStateDeclaration,
    OneInputStreamProcessFunction, PartitionedContext, Result, StateDeclaration,
    ValueStateDeclaration, WatermarkStrategy,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NewsEventType {
    Publish,
    Click,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewsEvent {
    pub news_id: i64,
    pub timestamp_ms: i64,
    pub kind: NewsEventType,
}

impl NewsEvent {
    pub fn publish(news_id: i64, timestamp_ms: i64) -> Self {
        Self {
            news_id,
            timestamp_ms,
            kind: NewsEventType::Publish,
        }
    }

    pub fn click(news_id: i64, timestamp_ms: i64) -> Self {
        Self {
            news_id,
            timestamp_ms,
            kind: NewsEventType::Click,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NewsClicks {
    pub news_id: i64,
    pub clicks: u64,
}

/// Input contains at most one publication per news ID. Records at or behind the
/// watermark are late. The count includes both publication time and the one-hour deadline.
pub struct CountNewsClicks {
    publish_time: ValueStateDeclaration<i64>,
    click_count: ValueStateDeclaration<u64>,
    pending_clicks: ListStateDeclaration<i64>,
}

impl CountNewsClicks {
    pub fn run(events: impl IntoIterator<Item = NewsEvent>) -> Result<Vec<NewsClicks>> {
        Self::stream(&ExecutionEnvironment::new(), events).collect()
    }

    /// Keep control events visible to callers who want to observe watermarks with
    /// `collect_events` or attach a downstream operator.
    pub fn stream(
        env: &ExecutionEnvironment,
        events: impl IntoIterator<Item = NewsEvent>,
    ) -> DataStream<NewsClicks> {
        let strategy = WatermarkStrategy {
            out_of_orderness_ms: 10_000,
            idle_timeout_ms: Some(30_000),
            ..WatermarkStrategy::default()
        };
        watermarked_source(env, events, |event| event.timestamp_ms, strategy)
            .with_name("news source")
            .key_by(|event| event.news_id)
            .with_key_selector_name("news_id")
            .process(Self {
                publish_time: ValueStateDeclaration::new("publish_time"),
                click_count: ValueStateDeclaration::new("click_count"),
                pending_clicks: ListStateDeclaration::new("pending_clicks"),
            })
            .with_name("CountNewsClicks")
    }
}

impl OneInputStreamProcessFunction<NewsEvent, NewsClicks> for CountNewsClicks {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![
            self.publish_time.declaration(),
            self.click_count.declaration(),
            self.pending_clicks.declaration(),
        ]
    }

    fn process_record(
        &mut self,
        event: NewsEvent,
        _: &mut Collector<NewsClicks>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let time = event.timestamp_ms;
        if time <= ctx.event_time_manager().current_time() {
            return Ok(()); // Behind the watermark.
        }
        let state = ctx.state_manager();
        match event.kind {
            NewsEventType::Publish => {
                let deadline = time.saturating_add(HOUR_MS);
                let mut pending = state.list_state(&self.pending_clicks)?;
                let cleanup = pending.get().first().copied();
                let clicks = pending
                    .get()
                    .iter()
                    .filter(|&&t| (time..=deadline).contains(&t))
                    .count();
                pending.clear();
                state.value_state(&self.publish_time)?.update(time);
                state.value_state(&self.click_count)?.update(clicks as u64);

                let clock = ctx.event_time_manager();
                if let Some(first_click) = cleanup {
                    clock.delete_timer(first_click.saturating_add(HOUR_MS));
                }
                clock.register_timer(deadline);
            }
            NewsEventType::Click => {
                let published = state.value_state(&self.publish_time)?.value().copied();
                if let Some(start) = published {
                    if (start..=start.saturating_add(HOUR_MS)).contains(&time) {
                        let mut count = state.value_state(&self.click_count)?;
                        count.update(count.value().copied().unwrap_or_default() + 1);
                    }
                } else {
                    // The click can arrive first. Bound the lifetime of the buffer
                    // even when the publication never arrives.
                    let mut pending = state.list_state(&self.pending_clicks)?;
                    let first = pending.get().is_empty();
                    pending.add(time);
                    if first {
                        ctx.event_time_manager()
                            .register_timer(time.saturating_add(HOUR_MS));
                    }
                }
            }
        }
        Ok(())
    }

    fn on_event_timer(
        &mut self,
        _: i64,
        out: &mut Collector<NewsClicks>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let news_id = *ctx.current_key::<i64>()?;
        let state = ctx.state_manager();
        let mut published = state.value_state(&self.publish_time)?;
        if published.value().is_none() {
            state.list_state(&self.pending_clicks)?.clear();
            return Ok(());
        }
        published.clear();
        let mut count = state.value_state(&self.click_count)?;
        out.collect(NewsClicks {
            news_id,
            clicks: count.value().copied().unwrap_or_default(),
        });
        count.clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use flink_datastream::{StreamEvent, WatermarkEvent};

    #[test]
    fn disorder_bound_watermarks_and_timer_output_are_in_event_order() -> Result<()> {
        let stream = CountNewsClicks::stream(
            &ExecutionEnvironment::new(),
            [
                NewsEvent::click(7, 10_000),
                NewsEvent::publish(7, 0), // exactly ten seconds behind the maximum
                NewsEvent::click(7, 5_000),
                NewsEvent::click(7, 15_000),
                NewsEvent::click(7, 4_999), // already covered by the watermark
                NewsEvent::click(7, HOUR_MS), // inclusive deadline
                NewsEvent::click(7, HOUR_MS + 1),
                NewsEvent::publish(8, HOUR_MS + 10_001), // closes ID 7
                NewsEvent::click(7, HOUR_MS),
            ],
        );
        let mark = |t| StreamEvent::watermark(WatermarkEvent::event_time(t));
        assert_eq!(
            stream.collect_events()?,
            [
                mark(-1),
                mark(4_999),
                mark(HOUR_MS - 10_001),
                mark(HOUR_MS - 10_000),
                StreamEvent::Record(NewsClicks {
                    news_id: 7,
                    clicks: 4
                }),
                mark(HOUR_MS),
                StreamEvent::Record(NewsClicks {
                    news_id: 8,
                    clicks: 0
                }),
            ]
        );
        Ok(())
    }

    #[test]
    fn pending_clicks_are_isolated_and_missing_publications_expire() -> Result<()> {
        let counts = CountNewsClicks::run([
            NewsEvent::click(1, 100),
            NewsEvent::click(2, 150),
            NewsEvent::click(3, 150),
            NewsEvent::publish(2, 125),
            NewsEvent::click(2, 124),   // before publication in event time
            NewsEvent::publish(1, 110), // its pending click was too early
            NewsEvent::click(2, 145),
            NewsEvent::click(3, HOUR_MS + 20_000),
            NewsEvent::publish(3, 100), // too late to recreate an expired buffer
        ])?;
        assert_eq!(
            counts,
            [
                NewsClicks {
                    news_id: 1,
                    clicks: 0
                },
                NewsClicks {
                    news_id: 2,
                    clicks: 2
                },
            ]
        );
        Ok(())
    }

    #[test]
    fn translated_source_and_local_watermarks_use_the_same_delay() -> Result<()> {
        let stream = CountNewsClicks::stream(
            &ExecutionEnvironment::new(),
            [NewsEvent::publish(4, 20_000)],
        );
        let plan = stream.compile_to_job_graph("CountNewsClicks")?;
        let source = &plan.job_graph.vertices[0];
        let strategy = plan.vertices[&source.id].operators[0]
            .watermark_strategy
            .as_ref()
            .unwrap();
        assert_eq!(strategy.out_of_orderness_ms, 10_000);
        assert_eq!(strategy.idle_timeout_ms, Some(30_000));
        let mark = strategy.watermark_for_max_timestamp(20_000);
        assert_eq!(
            stream.collect_events()?,
            [
                StreamEvent::watermark(WatermarkEvent::event_time(mark)),
                StreamEvent::Record(NewsClicks {
                    news_id: 4,
                    clicks: 0
                }),
            ]
        );
        Ok(())
    }
}
