package com.example.vacancyparser.scheduling;

import com.example.vacancyparser.ingestion.VacancyLink;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Scheduling bounded context persistence adapter.
 * Owns table {@code parse_jobs} with declarative {@link Transactional} boundaries.
 */
@Repository
public class ParseJobRepository {
    private static final RowMapper<ParseJob> JOB_MAPPER = (row, index) -> new ParseJob(
            row.getObject("id", UUID.class),
            row.getString("vacancy_id"),
            ParseJob.Status.valueOf(row.getString("status")),
            row.getString("error"),
            row.getString("traceparent"));

    private final Object baselineQueueLock = new Object();
    private final JdbcTemplate jdbc;

    public ParseJobRepository(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    @Transactional
    public List<ParseJob> enqueueBaselineSynchronized(List<VacancyLink> links, String traceparent) {
        synchronized (baselineQueueLock) {
            Map<VacancyLink, ParseJob> jobsByLink = new HashMap<>();
            List<ParseJob> jobs = new ArrayList<>(links.size());
            for (VacancyLink link : links) {
                jobs.add(jobsByLink.computeIfAbsent(link, l -> enqueueOne(l, traceparent)));
            }
            return List.copyOf(jobs);
        }
    }

    private ParseJob enqueueOne(VacancyLink link, String traceparent) {
        List<ParseJob> active = jdbc.query(
                "SELECT * FROM parse_jobs WHERE active_vacancy_id = ?", JOB_MAPPER, link.id());
        if (!active.isEmpty()) {
            return active.get(0);
        }
        UUID id = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO parse_jobs (id, vacancy_id, status, traceparent) VALUES (?, ?, 'QUEUED', ?)",
                id, link.id(), traceparent);
        return new ParseJob(id, link.id(), ParseJob.Status.QUEUED, null, traceparent);
    }

    @Transactional(readOnly = true)
    public Map<String, ParseJob> loadActiveJobsByVacancyId(List<String> vacancyIds) {
        if (vacancyIds.isEmpty()) {
            return Map.of();
        }
        String placeholders = String.join(",", Collections.nCopies(vacancyIds.size(), "?"));
        List<ParseJob> found = jdbc.query(
                "SELECT * FROM parse_jobs WHERE active_vacancy_id IN (" + placeholders + ")",
                JOB_MAPPER,
                vacancyIds.toArray());
        Map<String, ParseJob> map = new HashMap<>(found.size() * 2);
        for (ParseJob job : found) {
            map.put(job.vacancyId(), job);
        }
        return map;
    }

    @Transactional(readOnly = true)
    public Optional<ParseJob> findActiveByVacancyId(String vacancyId) {
        return jdbc.query("SELECT * FROM parse_jobs WHERE active_vacancy_id = ?", JOB_MAPPER, vacancyId)
                .stream()
                .findFirst();
    }

    @Transactional
    public void insertQueuedBatch(List<ParseJob> jobs) {
        jdbc.batchUpdate(
                "INSERT INTO parse_jobs (id, vacancy_id, status, traceparent) VALUES (?, ?, 'QUEUED', ?)",
                new BatchPreparedStatementSetter() {
                    @Override
                    public void setValues(PreparedStatement ps, int i) throws SQLException {
                        ParseJob job = jobs.get(i);
                        ps.setObject(1, job.id());
                        ps.setString(2, job.vacancyId());
                        ps.setString(3, job.traceparent());
                    }

                    @Override
                    public int getBatchSize() {
                        return jobs.size();
                    }
                });
    }

    @Transactional
    public ParseJob insertQueuedSingle(String vacancyId, String traceparent) {
        UUID id = UUID.randomUUID();
        jdbc.update(
                "INSERT INTO parse_jobs (id, vacancy_id, status, traceparent) VALUES (?, ?, 'QUEUED', ?)",
                id, vacancyId, traceparent);
        return new ParseJob(id, vacancyId, ParseJob.Status.QUEUED, null, traceparent);
    }

    @Transactional(readOnly = true)
    public List<ParseJob> queuedJobs(int limit) {
        return jdbc.query("""
                SELECT * FROM parse_jobs WHERE status = 'QUEUED' ORDER BY submitted_at, id LIMIT ?
                """, JOB_MAPPER, limit);
    }

    @Transactional
    public boolean markRunning(UUID id) {
        return jdbc.update("UPDATE parse_jobs SET status = 'RUNNING' WHERE id = ? AND status = 'QUEUED'", id) == 1;
    }

    @Transactional
    public void requeue(UUID id) {
        jdbc.update("UPDATE parse_jobs SET status = 'QUEUED' WHERE id = ? AND status = 'RUNNING'", id);
    }

    @Transactional
    public void recoverInterruptedJobs() {
        jdbc.update("UPDATE parse_jobs SET status = 'QUEUED' WHERE status = 'RUNNING'");
    }

    @Transactional
    public void markSucceeded(UUID id) {
        int updated = jdbc.update("UPDATE parse_jobs SET status = 'SUCCEEDED' WHERE id = ?", id);
        if (updated == 0) {
            throw new IllegalStateException("Заявка не найдена при завершении: " + id);
        }
    }

    @Transactional
    public void fail(UUID id, String error) {
        jdbc.update("UPDATE parse_jobs SET status = 'FAILED', error = ? WHERE id = ?", error, id);
    }

    @Transactional(readOnly = true)
    public Optional<ParseJob> findById(UUID id) {
        return jdbc.query("SELECT * FROM parse_jobs WHERE id = ?", JOB_MAPPER, id).stream().findFirst();
    }
}
