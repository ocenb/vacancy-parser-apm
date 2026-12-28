package com.example.vacancyparser.scheduling;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import com.example.vacancyparser.ingestion.HabrVacancyParser;
import com.example.vacancyparser.ingestion.VacancyLink;
import com.example.vacancyparser.observability.ParsingMetrics;
import com.example.vacancyparser.observability.PerformanceProperties;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

/**
 * Scheduling bounded context worker orchestrating sync and async parsing across
 * a fixed-size {@link ThreadPoolExecutor} backed by an O(1) bounded {@link ArrayBlockingQueue}.
 */
@Service
public class VacancyWorker {
    private static final Logger log = LoggerFactory.getLogger(VacancyWorker.class);
    private static final int WORKER_COUNT = 8;
    private static final int QUEUE_CAPACITY = 64;

    private final Object baselineParseLock = new Object();

    private final ParseJobRepository jobRepository;
    private final ParseJobService jobService;
    private final VacancyCatalogRepository catalogRepository;
    private final HabrVacancyParser parser;
    private final ParsingMetrics metrics;
    private final PerformanceProperties properties;
    private final Tracer tracer;
    private final Propagator propagator;
    private final ThreadPoolExecutor workers;

    public VacancyWorker(
            ParseJobRepository jobRepository,
            ParseJobService jobService,
            VacancyCatalogRepository catalogRepository,
            HabrVacancyParser parser,
            ParsingMetrics metrics,
            PerformanceProperties properties,
            Tracer tracer,
            Propagator propagator) {
        this.jobRepository = jobRepository;
        this.jobService = jobService;
        this.catalogRepository = catalogRepository;
        this.parser = parser;
        this.metrics = metrics;
        this.properties = properties;
        this.tracer = tracer;
        this.propagator = propagator;
        AtomicInteger sequence = new AtomicInteger();
        this.workers = new ThreadPoolExecutor(
                WORKER_COUNT,
                WORKER_COUNT,
                0,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(QUEUE_CAPACITY),
                task -> new Thread(task, "vacancy-parse-" + sequence.incrementAndGet()));
    }

    @PostConstruct
    void recoverInterruptedJobs() {
        jobRepository.recoverInterruptedJobs();
    }

    @Scheduled(initialDelay = 500, fixedDelay = 500)
    void dispatch() {
        int capacity = workers.getQueue().remainingCapacity();
        if (capacity == 0 || workers.isShutdown()) {
            return;
        }
        for (ParseJob job : jobRepository.queuedJobs(capacity)) {
            if (jobRepository.markRunning(job.id())) {
                try {
                    workers.execute(() -> processAsyncJob(job));
                } catch (RejectedExecutionException ex) {
                    jobRepository.requeue(job.id());
                    return;
                }
            }
        }
    }

    public Vacancy parseAndSaveSync(VacancyLink link) {
        if (properties.isBaseline()) {
            synchronized (baselineParseLock) {
                return executeTracedParse(link, null, null);
            }
        }
        return executeTracedParse(link, null, null);
    }

    private void processAsyncJob(ParseJob job) {
        VacancyLink link = new VacancyLink(job.vacancyId());
        try {
            if (properties.isBaseline()) {
                synchronized (baselineParseLock) {
                    executeTracedParse(link, job.id(), job.traceparent());
                }
            } else {
                executeTracedParse(link, job.id(), job.traceparent());
            }
        } catch (HabrVacancyParser.SourceException ex) {
            if (!Thread.currentThread().isInterrupted()) {
                jobRepository.fail(job.id(), ex.getMessage());
            }
        } catch (RuntimeException ex) {
            log.error("Failed to process job {}", job.id(), ex);
            jobRepository.fail(job.id(), "Внутренняя ошибка при обработке вакансии");
        }
    }

    private Vacancy executeTracedParse(VacancyLink link, UUID jobId, String parentTraceparent) {
        Span span = startParseSpan(link, jobId, parentTraceparent);
        long startNanos = System.nanoTime();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            HabrVacancyParser.ParsedResult parsed = parser.fetchAndParse(link);
            long dbSaveNanos = persistTraced(jobId, parsed.vacancy());
            long totalNanos = System.nanoTime() - startNanos;
            metrics.recordParsingDuration(totalNanos);
            metrics.recordSuccess();
            parser.logStageTimings(link.id(), parsed, dbSaveNanos, totalNanos);
            return parsed.vacancy();
        } catch (HabrVacancyParser.SourceException ex) {
            long totalNanos = System.nanoTime() - startNanos;
            metrics.recordParsingDuration(totalNanos);
            metrics.recordError(ex.reasonCode());
            span.tag("error.reason", ex.reasonCode());
            span.error(ex);
            throw ex;
        } catch (RuntimeException ex) {
            long totalNanos = System.nanoTime() - startNanos;
            metrics.recordParsingDuration(totalNanos);
            metrics.recordError("unexpected_error");
            span.error(ex);
            throw ex;
        } finally {
            span.end();
        }
    }

    private Span startParseSpan(VacancyLink link, UUID jobId, String parentTraceparent) {
        if (jobId != null && parentTraceparent != null && !parentTraceparent.isBlank()) {
            return propagator.extract(
                            parentTraceparent,
                            (carrier, key) -> "traceparent".equalsIgnoreCase(key) ? carrier : null)
                    .name("vacancy.parse")
                    .kind(Span.Kind.CONSUMER)
                    .tag("vacancy.id", link.id())
                    .tag("perf.mode", properties.isBaseline() ? "baseline" : "optimized")
                    .tag("parse.trigger", "async")
                    .tag("messaging.system", "h2-parse-jobs")
                    .start();
        }
        return tracer.nextSpan().name("vacancy.parse")
                .tag("vacancy.id", link.id())
                .tag("perf.mode", properties.isBaseline() ? "baseline" : "optimized")
                .tag("parse.trigger", jobId == null ? "sync" : "async")
                .start();
    }

    private long persistTraced(UUID jobId, Vacancy vacancy) {
        Span dbSpan = tracer.nextSpan().name("vacancy.parse.db-save")
                .tag("vacancy.id", vacancy.id())
                .tag("vacancy.skills.count", String.valueOf(vacancy.skills().size()))
                .tag("perf.mode", properties.isBaseline() ? "baseline" : "optimized")
                .start();
        long start = System.nanoTime();
        long dbSaveNanos;
        try (Tracer.SpanInScope ignored = tracer.withSpan(dbSpan)) {
            if (jobId == null) {
                catalogRepository.saveVacancy(vacancy);
            } else {
                jobService.completeJob(jobId, vacancy);
            }
            dbSaveNanos = System.nanoTime() - start;
        } catch (RuntimeException ex) {
            dbSpan.error(ex);
            throw ex;
        } finally {
            dbSpan.end();
        }
        metrics.recordStageDuration("db_save", dbSaveNanos);
        metrics.recordDbSave(catalogRepository.countVacancies());
        return dbSaveNanos;
    }

    @PreDestroy
    void stop() {
        workers.shutdown();
        try {
            if (!workers.awaitTermination(12, TimeUnit.SECONDS)) {
                workers.shutdownNow();
            }
        } catch (InterruptedException ex) {
            workers.shutdownNow();
            Thread.currentThread().interrupt();
        }
    }
}
