package org.apache.flink.rustbridge;

import org.apache.flink.streaming.api.TimeDomain;

import java.io.Serializable;
import java.util.Arrays;
import java.util.TreeSet;

/** Two independent frontiers, with deterministic order across all eligible timers. */
final class WorkerTimers implements Serializable {
    private static final long serialVersionUID = 1L;
    private final TreeSet<Timer> event = new TreeSet<>();
    private final TreeSet<Timer> processing = new TreeSet<>();
    private long watermark = Long.MIN_VALUE;
    private Long processingTime;

    // Keys are immutable wire bytes, never the potentially mutable object returned to the UDF.
    private record Timer(long timestamp, byte[] key) implements Comparable<Timer>, Serializable {
        @Override public int compareTo(Timer other) {
            int order = Long.compare(timestamp, other.timestamp);
            return order != 0 ? order : Arrays.compareUnsigned(key, other.key);
        }
    }

    @FunctionalInterface
    interface Callback {
        void fire(byte[] key, long timestamp, TimeDomain domain) throws Exception;
    }

    long watermark() {
        return watermark;
    }

    long processingTime() {
        return processingTime == null ? System.currentTimeMillis() : processingTime;
    }

    void register(TimeDomain domain, byte[] key, long timestamp) {
        queue(domain).add(new Timer(timestamp, key));
    }

    void delete(TimeDomain domain, byte[] key, long timestamp) {
        queue(domain).remove(new Timer(timestamp, key));
    }

    private TreeSet<Timer> queue(TimeDomain domain) {
        return domain == TimeDomain.EVENT_TIME ? event : processing;
    }

    private static Timer due(TreeSet<Timer> queue, long limit) {
        return !queue.isEmpty() && queue.first().timestamp() <= limit ? queue.first() : null;
    }

    void advance(long nextWatermark, long now, Callback callback) throws Exception {
        if (nextWatermark < watermark || (processingTime != null && now < processingTime)) {
            throw new IllegalArgumentException("Worker clocks cannot move backwards");
        }
        watermark = nextWatermark;
        processingTime = now;
        // Re-read both heads after every callback. It can delete or schedule other due timers.
        while (true) {
            Timer e = due(event, watermark);
            Timer p = due(processing, now);
            if (e == null && p == null) {
                return;
            }
            TimeDomain domain = p == null || (e != null && e.timestamp() <= p.timestamp())
                    ? TimeDomain.EVENT_TIME : TimeDomain.PROCESSING_TIME;
            Timer timer = queue(domain).pollFirst();
            try {
                callback.fire(timer.key(), timer.timestamp(), domain);
            } catch (Exception failure) {
                // A recoverable worker error must not silently consume the failed timer.
                queue(domain).add(timer);
                throw failure;
            }
        }
    }
}
