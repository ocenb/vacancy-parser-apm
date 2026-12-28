package com.example.vacancyparser;

import static org.assertj.core.api.Assertions.assertThat;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:vacancy-baseline-check;DB_CLOSE_DELAY=-1",
        "app.performance.mode=baseline",
        "app.seed.count=80",
        "management.otlp.tracing.export.enabled=false"
})
class BaselineModeTest {
    @Autowired VacancyCatalogRepository catalogRepository;

    @Test
    void baselineSchemaUsesTableScansAndReturnsSeededVacancies() {
        Map<String, String> plans = catalogRepository.explainPlans();
        assertThat(plans.get("mode")).isEqualTo("baseline");
        assertThat(plans.get("vacancies_by_city")).containsIgnoringCase("tableScan");
        assertThat(plans.get("skills_by_vacancy_id")).containsIgnoringCase("tableScan");

        List<Vacancy> moscow = catalogRepository.findVacancies("Москва", "Java", "publishedAt", true, 20);
        assertThat(moscow).isNotEmpty();
        assertThat(moscow).allSatisfy(v -> {
            assertThat(v.city()).isEqualTo("Москва");
            assertThat(v.skills()).contains("Java");
        });
    }
}
