package com.example.vacancyparser.catalog;

import com.example.vacancyparser.observability.PerformanceProperties;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.BatchPreparedStatementSetter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;

/**
 * Vacancy Catalog bounded context persistence adapter.
 * Owns tables {@code vacancies} and {@code vacancy_skills} using declarative {@link Transactional} boundaries.
 */
@Repository
public class VacancyCatalogRepository {
    private static final Logger log = LoggerFactory.getLogger(VacancyCatalogRepository.class);
    private static final int SKILLS_BATCH_CHUNK_SIZE = 500;

    private static final String[] SEED_CITIES = {
            "Москва", "Санкт-Петербург", "Казань", "Новосибирск", "Екатеринбург", "Тюмень", "Нижний Новгород"
    };
    private static final String[] SEED_SKILLS = {
            "Java", "Spring Boot", "PostgreSQL", "Kafka", "Docker", "Kubernetes",
            "Prometheus", "Grafana", "OpenTelemetry", "Redis", "Git", "SQL"
    };

    private final Object baselineCatalogLock = new Object();
    private final JdbcTemplate jdbc;
    private final PerformanceProperties properties;

    public VacancyCatalogRepository(JdbcTemplate jdbc, PerformanceProperties properties) {
        this.jdbc = jdbc;
        this.properties = properties;
    }

    @Transactional
    public void saveVacancy(Vacancy vacancy) {
        if (properties.isBaseline()) {
            synchronized (baselineCatalogLock) {
                upsertVacancyRow(vacancy);
                jdbc.update("DELETE FROM vacancy_skills WHERE vacancy_id = ?", vacancy.id());
                for (String skill : vacancy.skills()) {
                    jdbc.update("INSERT INTO vacancy_skills (vacancy_id, skill) VALUES (?, ?)", vacancy.id(), skill);
                }
            }
            return;
        }

        upsertVacancyRow(vacancy);
        jdbc.update("DELETE FROM vacancy_skills WHERE vacancy_id = ?", vacancy.id());
        List<String> skills = vacancy.skills();
        if (!skills.isEmpty()) {
            jdbc.batchUpdate(
                    "INSERT INTO vacancy_skills (vacancy_id, skill) VALUES (?, ?)",
                    new BatchPreparedStatementSetter() {
                        @Override
                        public void setValues(PreparedStatement ps, int i) throws SQLException {
                            ps.setString(1, vacancy.id());
                            ps.setString(2, skills.get(i));
                        }

                        @Override
                        public int getBatchSize() {
                            return skills.size();
                        }
                    });
        }
    }

    private void upsertVacancyRow(Vacancy vacancy) {
        jdbc.update("""
                MERGE INTO vacancies (id, url, title, company, salary, requirements, city, published_at)
                KEY (id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                vacancy.id(), vacancy.url(), vacancy.title(), vacancy.company(),
                vacancy.salary(), vacancy.requirements(), vacancy.city(), vacancy.publishedAt());
    }

    @Transactional(readOnly = true)
    public List<Vacancy> findVacancies(String city, String skill, String sortBy, boolean descending, int limit) {
        if (properties.isBaseline()) {
            synchronized (baselineCatalogLock) {
                return findVacanciesBaseline(city, skill, sortBy, descending, limit);
            }
        }
        return findVacanciesOptimized(city, skill, sortBy, descending, limit);
    }

    /**
     * Baseline query path: coarse monitor lock + O(V * S) N+1 table scans on vacancy_skills + in-memory sort.
     */
    private List<Vacancy> findVacanciesBaseline(
            String city, String skill, String sortBy, boolean descending, int limit) {
        List<VacancyRow> rows;
        if (city != null && !city.isBlank()) {
            rows = jdbc.query(
                    "SELECT id, url, title, company, salary, requirements, city, published_at FROM vacancies WHERE city = ?",
                    VacancyCatalogRepository::mapVacancyRow,
                    city.strip());
        } else {
            rows = jdbc.query(
                    "SELECT id, url, title, company, salary, requirements, city, published_at FROM vacancies",
                    VacancyCatalogRepository::mapVacancyRow);
        }

        String skillFilter = skill == null || skill.isBlank() ? null : skill.strip();
        List<Vacancy> matched = new ArrayList<>(rows.size());
        for (VacancyRow row : rows) {
            List<String> skills = jdbc.queryForList(
                    "SELECT skill FROM vacancy_skills WHERE vacancy_id = ? ORDER BY skill ASC",
                    String.class,
                    row.id());
            if (skillFilter == null || skills.contains(skillFilter)) {
                matched.add(row.withSkills(skills));
            }
        }

        Comparator<Vacancy> comparator = buildComparator(sortBy, descending);
        List<Vacancy> sorted = matched.parallelStream().sorted(comparator).toList();
        if (limit > 0 && sorted.size() > limit) {
            return List.copyOf(sorted.subList(0, limit));
        }
        return sorted;
    }

    /**
     * Optimized query path: lock-free SQL filtering/sorting/LIMIT + batched IN-clause skills load
     * (1 SQL query when empty, 2 queries for 1 <= N <= 500, and 1 + ceil(N / 500) otherwise).
     */
    private List<Vacancy> findVacanciesOptimized(
            String city, String skill, String sortBy, boolean descending, int limit) {
        StringBuilder sql = new StringBuilder(
                "SELECT v.id, v.url, v.title, v.company, v.salary, v.requirements, v.city, v.published_at FROM vacancies v");
        List<Object> params = new ArrayList<>(3);
        List<String> predicates = new ArrayList<>(2);

        if (city != null && !city.isBlank()) {
            predicates.add("v.city = ?");
            params.add(city.strip());
        }
        if (skill != null && !skill.isBlank()) {
            predicates.add("EXISTS (SELECT 1 FROM vacancy_skills s WHERE s.vacancy_id = v.id AND s.skill = ?)");
            params.add(skill.strip());
        }
        if (!predicates.isEmpty()) {
            sql.append(" WHERE ").append(String.join(" AND ", predicates));
        }
        sql.append(" ORDER BY ").append(buildSqlOrderBy(sortBy, descending));
        if (limit > 0) {
            sql.append(" LIMIT ?");
            params.add(limit);
        }

        List<VacancyRow> rows = jdbc.query(sql.toString(), VacancyCatalogRepository::mapVacancyRow, params.toArray());
        if (rows.isEmpty()) {
            return List.of();
        }

        Map<String, List<String>> skillsByVacancy = loadSkillsBatch(rows);
        List<Vacancy> result = new ArrayList<>(rows.size());
        for (VacancyRow row : rows) {
            result.add(row.withSkills(skillsByVacancy.getOrDefault(row.id(), List.of())));
        }
        return result;
    }

    private static String buildSqlOrderBy(String sortBy, boolean descending) {
        String dir = descending ? "DESC" : "ASC";
        return switch (sortBy) {
            case "publishedAt" -> "v.published_at " + dir + ", v.id ASC";
            case "title" -> "LOWER(v.title) " + dir + ", v.id ASC";
            case "city" -> "CASE WHEN v.city IS NULL THEN 1 ELSE 0 END ASC, LOWER(v.city) " + dir + ", v.id ASC";
            default -> throw new IllegalArgumentException("Неподдерживаемый sortBy: " + sortBy);
        };
    }

    public static Comparator<Vacancy> buildComparator(String sortBy, boolean descending) {
        Comparator<String> stringDir = descending ? Comparator.reverseOrder() : Comparator.naturalOrder();
        Comparator<String> textOrder = Comparator.comparing((String s) -> s.toLowerCase(Locale.ROOT), stringDir);
        Comparator<LocalDate> dateOrder = descending ? Comparator.reverseOrder() : Comparator.naturalOrder();
        Comparator<Vacancy> primary = switch (sortBy) {
            case "publishedAt" -> Comparator.comparing(Vacancy::publishedAt, dateOrder);
            case "title" -> Comparator.comparing(Vacancy::title, textOrder);
            case "city" -> Comparator.comparing(Vacancy::city, Comparator.nullsLast(textOrder));
            default -> throw new IllegalArgumentException("Неподдерживаемый sortBy: " + sortBy);
        };
        return primary.thenComparing(Vacancy::id);
    }

    private Map<String, List<String>> loadSkillsBatch(List<VacancyRow> rows) {
        Map<String, List<String>> map = new HashMap<>(rows.size() * 2);
        for (int offset = 0; offset < rows.size(); offset += SKILLS_BATCH_CHUNK_SIZE) {
            int end = Math.min(offset + SKILLS_BATCH_CHUNK_SIZE, rows.size());
            List<VacancyRow> slice = rows.subList(offset, end);
            String placeholders = String.join(",", Collections.nCopies(slice.size(), "?"));
            Object[] ids = new Object[slice.size()];
            for (int i = 0; i < slice.size(); i++) {
                ids[i] = slice.get(i).id();
            }
            jdbc.query(
                    "SELECT vacancy_id, skill FROM vacancy_skills WHERE vacancy_id IN (" + placeholders + ") ORDER BY vacancy_id, skill ASC",
                    rs -> {
                        String vid = rs.getString("vacancy_id");
                        String sk = rs.getString("skill");
                        map.computeIfAbsent(vid, k -> new ArrayList<>(6)).add(sk);
                    },
                    ids);
        }
        return map;
    }

    @Transactional(readOnly = true)
    public long countVacancies() {
        Long value = jdbc.queryForObject("SELECT COUNT(*) FROM vacancies", Long.class);
        return value == null ? 0L : value;
    }

    @Transactional(readOnly = true)
    public Map<String, String> explainPlans() {
        Map<String, String> plans = new LinkedHashMap<>();
        plans.put("mode", properties.isBaseline() ? "baseline" : "optimized");
        plans.put("vacancies_by_city", queryExplain(
                "EXPLAIN ANALYZE SELECT id, title, published_at FROM vacancies WHERE city = 'Москва' ORDER BY published_at DESC"));
        plans.put("skills_by_vacancy_id", queryExplain(
                "EXPLAIN ANALYZE SELECT skill FROM vacancy_skills WHERE vacancy_id = '200001'"));
        plans.put("vacancies_by_skill", queryExplain(
                "EXPLAIN ANALYZE SELECT v.id FROM vacancies v WHERE EXISTS (SELECT 1 FROM vacancy_skills s WHERE s.vacancy_id = v.id AND s.skill = 'Java')"));
        plans.put("load_answer_by_city_limit50", queryExplain(
                "EXPLAIN ANALYZE SELECT v.id, v.url, v.title, v.company, v.salary, v.requirements, v.city, v.published_at "
                        + "FROM vacancies v WHERE v.city = 'Москва' ORDER BY v.published_at DESC, v.id ASC LIMIT 50"));
        plans.put("load_answer_by_skill_title_limit50", queryExplain(
                "EXPLAIN ANALYZE SELECT v.id, v.url, v.title, v.company, v.salary, v.requirements, v.city, v.published_at "
                        + "FROM vacancies v WHERE EXISTS (SELECT 1 FROM vacancy_skills s WHERE s.vacancy_id = v.id AND s.skill = 'Java') "
                        + "ORDER BY LOWER(v.title) ASC, v.id ASC LIMIT 50"));
        plans.put("load_skills_batch_in", queryExplain(
                "EXPLAIN ANALYZE SELECT vacancy_id, skill FROM vacancy_skills "
                        + "WHERE vacancy_id IN ('200001', '200002', '200003') ORDER BY vacancy_id, skill ASC"));
        return plans;
    }

    private String queryExplain(String explainSql) {
        List<String> rows = jdbc.queryForList(explainSql, String.class);
        return String.join("\n", rows);
    }

    @Transactional
    public void seedCatalog(int count) {
        log.info("Seeding {} vacancies into H2 for benchmarking (mode={})",
                count, properties.isBaseline() ? "baseline" : "optimized");
        LocalDate baseDate = LocalDate.of(2026, 10, 1);
        List<String> seedIds = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            seedIds.add(String.valueOf(200_000 + i));
        }

        jdbc.batchUpdate("""
                MERGE INTO vacancies (id, url, title, company, salary, requirements, city, published_at)
                KEY (id) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """, new BatchPreparedStatementSetter() {
            @Override
            public void setValues(PreparedStatement ps, int i) throws SQLException {
                String id = seedIds.get(i);
                String city = SEED_CITIES[i % SEED_CITIES.length];
                ps.setString(1, id);
                ps.setString(2, "https://career.habr.com/vacancies/" + id);
                ps.setString(3, String.format(Locale.ROOT, "Java Backend Developer #%04d", i + 1));
                ps.setString(4, "TechCorp " + ((i % 25) + 1));
                ps.setString(5, "от " + (180 + (i % 15) * 15) + " 000 ₽");
                ps.setString(6, "Java, Spring Boot, PostgreSQL\n\n- Опыт промышленной разработки\n- Профилирование JVM");
                ps.setString(7, city);
                ps.setObject(8, baseDate.plusDays(i % 85));
            }

            @Override
            public int getBatchSize() {
                return count;
            }
        });

        for (int offset = 0; offset < seedIds.size(); offset += SKILLS_BATCH_CHUNK_SIZE) {
            int end = Math.min(offset + SKILLS_BATCH_CHUNK_SIZE, seedIds.size());
            List<String> slice = seedIds.subList(offset, end);
            String placeholders = String.join(",", Collections.nCopies(slice.size(), "?"));
            jdbc.update("DELETE FROM vacancy_skills WHERE vacancy_id IN (" + placeholders + ")", slice.toArray());
        }

        List<Object[]> skillRows = new ArrayList<>(count * 6);
        for (int i = 0; i < count; i++) {
            String id = seedIds.get(i);
            for (int k = 0; k < 6; k++) {
                skillRows.add(new Object[] {id, SEED_SKILLS[(i + k) % SEED_SKILLS.length]});
            }
        }
        jdbc.batchUpdate("INSERT INTO vacancy_skills (vacancy_id, skill) VALUES (?, ?)", skillRows);
    }

    private static VacancyRow mapVacancyRow(java.sql.ResultSet row, int index) throws SQLException {
        return new VacancyRow(
                row.getString("id"),
                row.getString("url"),
                row.getString("title"),
                row.getString("company"),
                row.getString("salary"),
                row.getString("requirements"),
                row.getString("city"),
                row.getObject("published_at", LocalDate.class));
    }

    private record VacancyRow(
            String id,
            String url,
            String title,
            String company,
            String salary,
            String requirements,
            String city,
            LocalDate publishedAt) {
        Vacancy withSkills(List<String> skills) {
            return new Vacancy(id, url, title, company, salary, requirements, city, publishedAt, skills);
        }
    }
}
