package com.example.vacancyparser;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import com.example.vacancyparser.observability.PerformanceProperties;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.time.LocalDate;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import javax.sql.DataSource;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

class ModeEquivalenceAndConcurrencyTest {

    @Test
    void baselineAndOptimizedReturnIdenticalResultsAndOptimizedEliminatesNPlusOne() {
        AtomicInteger baselineQueries = new AtomicInteger();
        AtomicInteger optimizedQueries = new AtomicInteger();

        VacancyCatalogRepository baselineRepo = createRepository("baseline", "eq-baseline", 120, baselineQueries);
        VacancyCatalogRepository optimizedRepo = createRepository("optimized", "eq-optimized", 120, optimizedQueries);

        List<QueryCase> cases = List.of(
                new QueryCase("Москва", null, "publishedAt", true, 20),
                new QueryCase(null, "Java", "title", false, 20),
                new QueryCase(null, null, "city", false, 30),
                new QueryCase("Москва", "Java", "title", true, 15),
                new QueryCase(null, null, "publishedAt", true, 50)
        );

        for (QueryCase qc : cases) {
            baselineQueries.set(0);
            List<Vacancy> baseRes = baselineRepo.findVacancies(qc.city(), qc.skill(), qc.sortBy(), qc.desc(), qc.limit());
            int baseSqlCount = baselineQueries.get();

            optimizedQueries.set(0);
            List<Vacancy> optRes = optimizedRepo.findVacancies(qc.city(), qc.skill(), qc.sortBy(), qc.desc(), qc.limit());
            int optSqlCount = optimizedQueries.get();

            assertThat(optRes)
                    .as("Results must match identically for %s", qc)
                    .isEqualTo(baseRes);
            assertThat(optSqlCount)
                    .as("Optimized must use exactly 2 SQL queries for 1<=N<=500 (%s)", qc)
                    .isEqualTo(2);
            assertThat(baseSqlCount)
                    .as("Baseline exhibits N+1 SQL queries (%s)", qc)
                    .isGreaterThan(10);
        }

        // Empty result set executes strictly 1 SQL query (skips skills IN-batch)
        optimizedQueries.set(0);
        assertThat(optimizedRepo.findVacancies("НесуществующийГород", null, "publishedAt", true, 20)).isEmpty();
        assertThat(optimizedQueries.get()).isEqualTo(1);
    }

    @Test
    void baselineAndOptimizedPreserveLongUnicodeRequirementsEquivalently() {
        VacancyCatalogRepository baselineRepo = createRepository("baseline", "eq-unicode-base", 0, new AtomicInteger());
        VacancyCatalogRepository optimizedRepo = createRepository("optimized", "eq-unicode-opt", 0, new AtomicInteger());

        int[] lengths = {15_999, 16_000, 16_001};
        String prefix = "Кириллица-Java-🔥-";
        String filler = "Требования-Юникод-";
        for (int i = 0; i < lengths.length; i++) {
            int len = lengths[i];
            StringBuilder sb = new StringBuilder(len + 32);
            sb.append(prefix);
            while (sb.length() < len) {
                sb.append(filler);
            }
            String req = sb.substring(0, len);
            Vacancy vacancy = new Vacancy(
                    "8800" + i,
                    "https://career.habr.com/vacancies/8800" + i,
                    "Unicode Vacancy " + len,
                    "EquivCorp",
                    "от 200 000 ₽",
                    req,
                    "Москва",
                    LocalDate.of(2026, 12, 10 + i),
                    List.of("Java", "OpenTelemetry"));
            baselineRepo.saveVacancy(vacancy);
            optimizedRepo.saveVacancy(vacancy);
        }

        List<Vacancy> baseRes = baselineRepo.findVacancies("Москва", "OpenTelemetry", "publishedAt", true, 10);
        List<Vacancy> optRes = optimizedRepo.findVacancies("Москва", "OpenTelemetry", "publishedAt", true, 10);

        assertThat(optRes).hasSize(3).isEqualTo(baseRes);
        assertThat(optRes).extracting(v -> v.requirements().length()).containsExactly(16_001, 16_000, 15_999);
    }

    @Test
    void schemaScriptsUpgradeLegacyDatabaseWithVarcharLimitAndMissingTraceparent() {
        DriverManagerDataSource ds = new DriverManagerDataSource(
                "jdbc:h2:mem:legacy-upgrade-check;DB_CLOSE_DELAY=-1", "sa", "");
        JdbcTemplate jdbc = new JdbcTemplate(ds);
        jdbc.execute("""
                CREATE TABLE vacancies (
                    id VARCHAR(20) PRIMARY KEY,
                    url VARCHAR(150) NOT NULL,
                    title VARCHAR(500) NOT NULL,
                    company VARCHAR(500) NOT NULL,
                    salary VARCHAR(500),
                    requirements VARCHAR(16000),
                    city VARCHAR(1000),
                    published_at DATE NOT NULL
                );
                CREATE TABLE parse_jobs (
                    id UUID PRIMARY KEY,
                    vacancy_id VARCHAR(20) NOT NULL,
                    status VARCHAR(9) NOT NULL,
                    submitted_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
                    error VARCHAR(500)
                );
                """);

        new ResourceDatabasePopulator(new ClassPathResource("schema-optimized.sql")).execute(ds);

        PerformanceProperties props = new PerformanceProperties();
        props.getPerformance().setMode("optimized");
        VacancyCatalogRepository repo = new VacancyCatalogRepository(jdbc, props);

        String longText = "Б".repeat(16_001);
        repo.saveVacancy(new Vacancy(
                "990001", "https://career.habr.com/vacancies/990001", "Legacy Upgrade", "Corp",
                null, longText, "Москва", LocalDate.of(2026, 12, 15), List.of("Java")));
        assertThat(repo.findVacancies("Москва", "Java", "publishedAt", true, 5).get(0).requirements())
                .hasSize(16_001);

        jdbc.update(
                "INSERT INTO parse_jobs (id, vacancy_id, status, traceparent) VALUES (RANDOM_UUID(), '990001', 'QUEUED', ?)",
                "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01");
        assertThat(jdbc.queryForObject("SELECT traceparent FROM parse_jobs WHERE vacancy_id = '990001'", String.class))
                .startsWith("00-4bf92f3577b34da6a3ce929d0e0e4736-");
    }

    private VacancyCatalogRepository createRepository(String mode, String dbName, int seedCount, AtomicInteger counter) {
        DriverManagerDataSource raw = new DriverManagerDataSource(
                "jdbc:h2:mem:" + dbName + ";DB_CLOSE_DELAY=-1", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema-" + mode + ".sql")).execute(raw);

        DataSource countingDs = wrapCountingDataSource(raw, counter);
        JdbcTemplate jdbc = new JdbcTemplate(countingDs);

        PerformanceProperties props = new PerformanceProperties();
        props.getPerformance().setMode(mode);
        props.getSeed().setCount(seedCount);

        VacancyCatalogRepository repo = new VacancyCatalogRepository(jdbc, props);
        if (seedCount > 0) {
            repo.seedCatalog(seedCount);
        }
        return repo;
    }

    private DataSource wrapCountingDataSource(DataSource delegate, AtomicInteger counter) {
        return (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(),
                new Class<?>[] {DataSource.class},
                (proxy, method, args) -> {
                    Object result = method.invoke(delegate, args);
                    if ("getConnection".equals(method.getName()) && result instanceof Connection conn) {
                        return wrapCountingConnection(conn, counter);
                    }
                    return result;
                });
    }

    private Connection wrapCountingConnection(Connection delegate, AtomicInteger counter) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] {Connection.class},
                (proxy, method, args) -> {
                    if ("prepareStatement".equals(method.getName()) || "createStatement".equals(method.getName())) {
                        counter.incrementAndGet();
                    }
                    return method.invoke(delegate, args);
                });
    }

    private record QueryCase(String city, String skill, String sortBy, boolean desc, int limit) {}
}
