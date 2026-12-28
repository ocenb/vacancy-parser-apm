package com.example.vacancyparser;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import com.example.vacancyparser.ingestion.VacancyLink;
import com.example.vacancyparser.scheduling.ParseJob;
import com.example.vacancyparser.scheduling.ParseJobRepository;
import com.example.vacancyparser.scheduling.ParseJobService;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import org.junit.jupiter.api.Test;
import org.springframework.aop.support.AopUtils;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:vacancy-repo-apm;DB_CLOSE_DELAY=-1",
        "management.otlp.tracing.export.enabled=false"
})
class VacancyRepositoryTest {
    @Autowired VacancyCatalogRepository catalogRepository;
    @Autowired ParseJobRepository jobRepository;
    @Autowired ParseJobService jobService;

    @Test
    void savesAndQueriesVacancyWithSkillsAndDeduplicatesJobs() {
        VacancyLink link = new VacancyLink("777001");
        List<ParseJob> jobs = jobService.enqueue(List.of(link, link));
        assertThat(jobs).hasSize(2);
        assertThat(jobs.get(0).id()).isEqualTo(jobs.get(1).id());

        assertThat(jobRepository.markRunning(jobs.get(0).id())).isTrue();
        Vacancy vacancy = new Vacancy(
                "777001",
                link.url(),
                "Java Performance Engineer",
                "TestCorp",
                "от 250 000 ₽",
                "Java, Prometheus",
                "Москва",
                LocalDate.of(2026, 12, 1),
                List.of("Java", "Prometheus", "Grafana"));
        jobService.completeJob(jobs.get(0).id(), vacancy);

        assertThat(jobService.findJob(jobs.get(0).id()))
                .isPresent()
                .get()
                .extracting(ParseJob::status)
                .isEqualTo(ParseJob.Status.SUCCEEDED);

        List<Vacancy> found = catalogRepository.findVacancies("Москва", "Grafana", "publishedAt", true, 10);
        assertThat(found).hasSize(1);
        assertThat(found.get(0).skills()).containsExactly("Grafana", "Java", "Prometheus");
    }

    @Test
    void handlesConcurrentEnqueueOfSameLinkWithoutErrors() throws Exception {
        VacancyLink link = new VacancyLink("777099");
        int threads = 16;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        try {
            List<Callable<List<ParseJob>>> tasks = new ArrayList<>();
            for (int i = 0; i < threads; i++) {
                tasks.add(() -> jobService.enqueue(List.of(link)));
            }
            List<Future<List<ParseJob>>> futures = pool.invokeAll(tasks);
            Set<UUID> uniqueJobIds = futures.stream()
                    .map(f -> {
                        try {
                            return f.get().get(0).id();
                        } catch (Exception ex) {
                            throw new RuntimeException(ex);
                        }
                    })
                    .collect(Collectors.toSet());
            assertThat(uniqueJobIds).hasSize(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void persistsFullLongUnicodeRequirementsWithoutTruncation() {
        int[] lengths = {15_999, 16_000, 16_001};
        String prefix = "Требования-Java-🚀-";
        String filler = "Кириллица-Юникод-";
        for (int i = 0; i < lengths.length; i++) {
            int targetLen = lengths[i];
            StringBuilder sb = new StringBuilder(targetLen + 32);
            sb.append(prefix);
            while (sb.length() < targetLen) {
                sb.append(filler);
            }
            String req = sb.substring(0, targetLen);
            String id = "77705" + i;
            String city = "Тюмень-" + targetLen;
            Vacancy vacancy = new Vacancy(
                    id,
                    "https://career.habr.com/vacancies/" + id,
                    "Long Unicode Description " + targetLen,
                    "TestCorp",
                    null,
                    req,
                    city,
                    LocalDate.of(2026, 12, 2),
                    List.of("Java"));

            catalogRepository.saveVacancy(vacancy);

            List<Vacancy> loaded = catalogRepository.findVacancies(city, "Java", "publishedAt", true, 5);
            assertThat(loaded).hasSize(1);
            assertThat(loaded.get(0).requirements()).isEqualTo(req);
            assertThat(loaded.get(0).requirements().length()).isEqualTo(targetLen);
        }
    }

    @Test
    void declarativeTransactionalRollsBackVacancyWhenJobCompletionFails() {
        assertThat(AopUtils.isAopProxy(catalogRepository)).isTrue();
        assertThat(AopUtils.isAopProxy(jobRepository)).isTrue();
        assertThat(AopUtils.isAopProxy(jobService)).isTrue();

        Vacancy orphanVacancy = new Vacancy(
                "777888",
                "https://career.habr.com/vacancies/777888",
                "Rollback Check Vacancy",
                "TestCorp",
                null,
                "Java",
                "Самара",
                LocalDate.of(2026, 12, 3),
                List.of("Java"));

        UUID missingJobId = UUID.randomUUID();
        assertThatThrownBy(() -> jobService.completeJob(missingJobId, orphanVacancy))
                .isInstanceOf(IllegalStateException.class);

        // Because completeJob is @Transactional, saving the vacancy must roll back when markSucceeded fails
        assertThat(catalogRepository.findVacancies("Самара", null, "publishedAt", true, 5)).isEmpty();
    }
}
