package com.example.vacancyparser;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import com.example.vacancyparser.ingestion.HabrVacancyParser;
import com.example.vacancyparser.ingestion.MockHabrController;
import com.example.vacancyparser.ingestion.VacancyLink;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
        "spring.datasource.url=jdbc:h2:mem:vacancy-perf-modes;DB_CLOSE_DELAY=-1",
        "app.performance.mode=optimized",
        "app.seed.count=120",
        "management.otlp.tracing.export.enabled=false"
})
@AutoConfigureMockMvc
@AutoConfigureObservability
class VacancyPerformanceModesTest {
    @Autowired VacancyCatalogRepository catalogRepository;
    @Autowired MockMvc mvc;
    @Autowired ObjectMapper mapper;

    @Test
    void baselineAndOptimizedParsersProduceIdenticalVacancyData() {
        VacancyLink link = new VacancyLink("500001");
        byte[] html = MockHabrController.renderVacancyHtml(500001L).getBytes(StandardCharsets.UTF_8);

        Vacancy baseline = HabrVacancyParser.parseBytesBaseline(link, html);
        Vacancy optimized = HabrVacancyParser.parseBytesOptimized(link, html, mapper);

        assertThat(optimized).isEqualTo(baseline);
        assertThat(optimized.skills()).hasSize(6);
    }

    @Test
    void optimizedSchemaUsesIndexesInExplainPlansAndExposesAllActuatorEndpoints() throws Exception {
        Map<String, String> plans = catalogRepository.explainPlans();
        assertThat(plans.get("mode")).isEqualTo("optimized");
        assertThat(plans.get("vacancies_by_city")).containsIgnoringCase("IDX_VACANCIES_CITY_PUBLISHED_AT");
        assertThat(plans.get("skills_by_vacancy_id")).doesNotContainIgnoringCase("tableScan");
        assertThat(plans.get("vacancies_by_skill")).doesNotContainIgnoringCase("tableScan");
        assertThat(plans.get("load_answer_by_city_limit50")).containsIgnoringCase("IDX_VACANCIES_CITY_PUBLISHED_AT");
        assertThat(plans.get("load_answer_by_skill_title_limit50")).containsIgnoringCase("PRIMARY_KEY_C");
        assertThat(plans.get("load_skills_batch_in")).doesNotContainIgnoringCase("tableScan");

        mvc.perform(get("/diagnostics/explain"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.mode").value("optimized"));

        mvc.perform(get("/actuator/health"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.status").value("UP"));

        mvc.perform(get("/actuator/info"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.app.name").value("Vacancy Parser APM"))
                .andExpect(jsonPath("$.app.variant").value("3"));

        mvc.perform(get("/actuator/metrics"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.names").isArray());

        mvc.perform(get("/actuator/metrics/http.server.requests"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.name").value("http.server.requests"))
                .andExpect(jsonPath("$.measurements[0].statistic").value("COUNT"));

        mvc.perform(get("/actuator/threaddump"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.threads").isArray());

        mvc.perform(get("/actuator/prometheus"))
                .andExpect(status().isOk())
                .andExpect(result -> assertThat(result.getResponse().getContentAsString())
                        .contains("vacancy_db_records_current"));
    }
}
