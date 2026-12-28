package com.example.vacancyparser.scheduling;

import com.example.vacancyparser.ingestion.VacancyLink;
import com.fasterxml.jackson.annotation.JsonIgnore;
import java.util.UUID;

/**
 * Domain entity owned by the Scheduling bounded context tracking async parsing jobs.
 */
public record ParseJob(UUID id, String vacancyId, Status status, String error, @JsonIgnore String traceparent) {
    public ParseJob(UUID id, String vacancyId, Status status, String error) {
        this(id, vacancyId, status, error, null);
    }

    public String getUrl() {
        return new VacancyLink(vacancyId).url();
    }

    public enum Status {
        QUEUED, RUNNING, SUCCEEDED, FAILED
    }
}
