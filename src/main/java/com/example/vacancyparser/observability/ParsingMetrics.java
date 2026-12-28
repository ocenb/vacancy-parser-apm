package com.example.vacancyparser.observability;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.springframework.stereotype.Component;

/**
 * Observability bounded context: registers and updates Micrometer/Prometheus meters using
 * {@link ConcurrentHashMap} caches (O(1) lock-free fast-path reads for existing uncollided keys
 * after lazy meter registration) and {@link AtomicLong} CAS gauges to avoid coarse monitor contention.
 */
@Component
public class ParsingMetrics {
    private final MeterRegistry registry;
    private final String mode;
    private final Timer parsingDuration;
    private final Counter successCounter;
    private final Counter dbRecordsSavedCounter;
    private final AtomicLong dbRecordsCurrent = new AtomicLong();
    private final ConcurrentHashMap<String, Timer> stageTimers = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<String, Counter> errorCounters = new ConcurrentHashMap<>();

    public ParsingMetrics(MeterRegistry registry, PerformanceProperties properties) {
        this.registry = registry;
        this.mode = properties.isBaseline() ? "baseline" : "optimized";
        this.parsingDuration = Timer.builder("vacancy.parsing.duration")
                .description("End-to-end duration of parsing and saving a single vacancy")
                .tag("mode", mode)
                .publishPercentileHistogram()
                .register(registry);
        this.successCounter = Counter.builder("vacancy.parsing.success")
                .description("Total number of successfully parsed vacancies")
                .tag("mode", mode)
                .register(registry);
        this.dbRecordsSavedCounter = Counter.builder("vacancy.db.records.saved")
                .description("Total number of vacancy records persisted into the database")
                .tag("mode", mode)
                .register(registry);
        Gauge.builder("vacancy.db.records.current", dbRecordsCurrent, AtomicLong::doubleValue)
                .description("Current total number of vacancy rows stored in H2")
                .tag("mode", mode)
                .register(registry);
    }

    public void recordParsingDuration(long durationNanos) {
        parsingDuration.record(durationNanos, TimeUnit.NANOSECONDS);
    }

    public void recordStageDuration(String stage, long durationNanos) {
        stageTimers.computeIfAbsent(stage, key -> Timer.builder("vacancy.parsing.stage.duration")
                        .description("Duration of an individual vacancy parsing stage")
                        .tag("stage", key)
                        .tag("mode", mode)
                        .publishPercentileHistogram()
                        .register(registry))
                .record(durationNanos, TimeUnit.NANOSECONDS);
    }

    public void recordSuccess() {
        successCounter.increment();
    }

    public void recordError(String reason) {
        errorCounters.computeIfAbsent(reason, key -> Counter.builder("vacancy.parsing.errors")
                        .description("Total number of failed vacancy parse attempts")
                        .tag("reason", key)
                        .tag("mode", mode)
                        .register(registry))
                .increment();
    }

    public void recordDbSave(long totalRowsInDb) {
        dbRecordsSavedCounter.increment();
        dbRecordsCurrent.set(totalRowsInDb);
    }

    public void setCurrentDbRecords(long totalRowsInDb) {
        dbRecordsCurrent.set(totalRowsInDb);
    }
}
