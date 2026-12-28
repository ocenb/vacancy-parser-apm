package com.example.vacancyparser.scheduling;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import com.example.vacancyparser.ingestion.VacancyLink;
import com.example.vacancyparser.observability.PerformanceProperties;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import io.micrometer.tracing.propagation.Propagator;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Scheduling bounded context application service.
 * Coordinates lock-free idempotent job enqueueing with W3C trace context propagation
 * and declarative {@link Transactional} job completion spanning the Catalog and Scheduling persistence adapters.
 */
@Service
public class ParseJobService {
    private static final int MAX_ENQUEUE_RETRIES = 3;

    private final ParseJobRepository jobRepository;
    private final VacancyCatalogRepository catalogRepository;
    private final PerformanceProperties properties;
    private final Tracer tracer;
    private final Propagator propagator;

    public ParseJobService(
            ParseJobRepository jobRepository,
            VacancyCatalogRepository catalogRepository,
            PerformanceProperties properties,
            Tracer tracer,
            Propagator propagator) {
        this.jobRepository = jobRepository;
        this.catalogRepository = catalogRepository;
        this.properties = properties;
        this.tracer = tracer;
        this.propagator = propagator;
    }

    public List<ParseJob> enqueue(List<VacancyLink> links) {
        String traceparent = captureCurrentTraceparent();
        if (properties.isBaseline()) {
            return jobRepository.enqueueBaselineSynchronized(links, traceparent);
        }
        return enqueueOptimized(links, traceparent);
    }

    private String captureCurrentTraceparent() {
        Span current = tracer.currentSpan();
        if (current == null) {
            return null;
        }
        String[] holder = new String[1];
        propagator.inject(current.context(), holder, (carrier, key, value) -> {
            if ("traceparent".equalsIgnoreCase(key)) {
                carrier[0] = value;
            }
        });
        return holder[0];
    }

    private List<ParseJob> enqueueOptimized(List<VacancyLink> links, String traceparent) {
        List<String> uniqueIds = links.stream().map(VacancyLink::id).distinct().toList();
        Map<String, ParseJob> activeMap = jobRepository.loadActiveJobsByVacancyId(uniqueIds);
        Map<String, ParseJob> resolved = new HashMap<>(uniqueIds.size() * 2);

        List<ParseJob> toInsert = new ArrayList<>();
        for (String vacancyId : uniqueIds) {
            ParseJob existing = activeMap.get(vacancyId);
            if (existing != null) {
                resolved.put(vacancyId, existing);
            } else {
                ParseJob created = new ParseJob(UUID.randomUUID(), vacancyId, ParseJob.Status.QUEUED, null, traceparent);
                toInsert.add(created);
                resolved.put(vacancyId, created);
            }
        }

        if (!toInsert.isEmpty()) {
            try {
                jobRepository.insertQueuedBatch(toInsert);
            } catch (DuplicateKeyException concurrentInsert) {
                for (ParseJob candidate : toInsert) {
                    resolved.put(candidate.vacancyId(), enqueueSingleLockFree(candidate.vacancyId(), traceparent));
                }
            }
        }

        List<ParseJob> result = new ArrayList<>(links.size());
        for (VacancyLink link : links) {
            result.add(resolved.get(link.id()));
        }
        return List.copyOf(result);
    }

    private ParseJob enqueueSingleLockFree(String vacancyId, String traceparent) {
        for (int attempt = 0; attempt < MAX_ENQUEUE_RETRIES; attempt++) {
            Optional<ParseJob> active = jobRepository.findActiveByVacancyId(vacancyId);
            if (active.isPresent()) {
                return active.get();
            }
            try {
                return jobRepository.insertQueuedSingle(vacancyId, traceparent);
            } catch (DuplicateKeyException race) {
                Optional<ParseJob> afterRace = jobRepository.findActiveByVacancyId(vacancyId);
                if (afterRace.isPresent()) {
                    return afterRace.get();
                }
            }
        }
        throw new IllegalStateException("Не удалось поставить заявку в очередь из-за конкурентного конфликта: " + vacancyId);
    }

    /**
     * Declarative transaction spanning both vacancy upsert and job status transition:
     * any failure rolls back both tables atomically.
     */
    @Transactional
    public void completeJob(UUID jobId, Vacancy vacancy) {
        catalogRepository.saveVacancy(vacancy);
        jobRepository.markSucceeded(jobId);
    }

    @Transactional(readOnly = true)
    public Optional<ParseJob> findJob(UUID id) {
        return jobRepository.findById(id);
    }
}
