package com.example.vacancyparser.ingestion;

import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;

/**
 * Deterministic local Habr Career HTML source enabled only for reproducible local load testing and demos.
 */
@RestController
@ConditionalOnProperty(name = "app.mock.enabled", havingValue = "true")
public class MockHabrController {
    private static final String[] CITIES = {
            "Москва", "Санкт-Петербург", "Казань", "Новосибирск", "Екатеринбург", "Тюмень", "Нижний Новгород"
    };
    private static final String[] ROLES = {
            "Senior Java Backend Developer",
            "Java Performance Engineer",
            "Middle Spring Boot Developer",
            "Staff Distributed Systems Engineer",
            "Lead JVM Platform Engineer"
    };
    private static final String[] COMPANIES = {
            "ФинТех Платформа", "Облачные Системы", "ДатаЛаб", "Сетевые Решения", "КиберЛогистика"
    };
    private static final String[] SKILLS = {
            "Java", "Spring Boot", "PostgreSQL", "Kafka", "Docker", "Kubernetes",
            "Prometheus", "Grafana", "OpenTelemetry", "Redis", "JMH", "GC Tuning"
    };

    private static final MediaType UTF8_HTML = new MediaType("text", "html", StandardCharsets.UTF_8);

    @GetMapping("/mock/vacancies/{id}")
    public ResponseEntity<byte[]> getVacancyHtml(@PathVariable long id) {
        if (id % 100 == 99) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND).build();
        }
        byte[] body = renderVacancyHtml(id).getBytes(StandardCharsets.UTF_8);
        return ResponseEntity.ok().contentType(UTF8_HTML).body(body);
    }

    public static String renderVacancyHtml(long id) {
        int idx = (int) Math.abs(id % 1000);
        String title = ROLES[idx % ROLES.length] + " #" + id;
        String company = COMPANIES[idx % COMPANIES.length];
        String city = CITIES[idx % CITIES.length];
        String salary = "от " + (200 + (idx % 12) * 20) + " 000 ₽";
        LocalDate date = LocalDate.of(2026, 10, 1).plusDays(idx % 80);

        StringBuilder chips = new StringBuilder(256);
        for (int i = 0; i < 6; i++) {
            chips.append("<div class=\"basic-chip\">")
                    .append(SKILLS[(idx + i) % SKILLS.length])
                    .append("</div>\n");
        }

        StringBuilder filler = new StringBuilder(8192);
        for (int i = 0; i < 45; i++) {
            filler.append("<div class=\"sidebar-card\" data-card=\"").append(i)
                    .append("\"><span>Похожая вакансия #").append(id + i)
                    .append(" — Java, Spring Boot, Highload, PostgreSQL, Prometheus</span></div>\n");
        }

        StringBuilder reqItems = new StringBuilder(1024);
        for (int i = 0; i < 12; i++) {
            reqItems.append("<li>Опыт коммерческой разработки на Java 21 и профилирования JVM, модуль ")
                    .append(i + 1).append(" (метрики, трассировка, анализ GC)</li>\n");
        }

        return """
                <!doctype html>
                <html lang="ru">
                <head>
                  <meta charset="UTF-8">
                  <title>%s — %s</title>
                  <script type="application/ld+json">
                  {
                    "@context": "https://schema.org",
                    "@type": "JobPosting",
                    "title": "%s",
                    "datePosted": "%s",
                    "hiringOrganization": { "@type": "Organization", "name": "%s" },
                    "jobLocation": { "@type": "Place", "address": { "@type": "PostalAddress", "addressLocality": "%s" } }
                  }
                  </script>
                </head>
                <body>
                  <header class="page-header"><nav class="top-nav">%s</nav></header>
                  <main class="vacancy-page">
                    <div class="vacancy-header__salary"><div class="basic-salary">%s</div></div>
                    <section class="content-section">
                      <h2>Требования</h2>
                      <div class="vacancy-meta">%s</div>
                    </section>
                    <section class="content-section">
                      <div class="vacancy-description__text">
                        <div>
                          <h3>О проекте</h3>
                          <p>Высоконагруженный сервис сбора и аналитики данных о рынке труда.</p>
                          <h3>Ожидания от кандидата:</h3>
                          <ul>%s</ul>
                          <p><strong>Что предстоит делать:</strong></p>
                          <ul>
                            <li>Проектировать и оптимизировать сервисы на Spring Boot</li>
                            <li>Настраивать наблюдаемость через Prometheus, Grafana и OpenTelemetry</li>
                          </ul>
                        </div>
                      </div>
                    </section>
                  </main>
                </body>
                </html>
                """.formatted(title, company, title, date, company, city, filler, salary, chips, reqItems);
    }
}
