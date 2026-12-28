package com.example.vacancyparser.ingestion;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.observability.ParsingMetrics;
import com.example.vacancyparser.observability.PerformanceProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.tracing.Span;
import io.micrometer.tracing.Tracer;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.time.LocalDate;
import java.time.format.DateTimeParseException;
import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.regex.Pattern;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.jsoup.nodes.Element;
import org.jsoup.select.Elements;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpStatusCodeException;
import org.springframework.web.client.RestClientException;
import org.springframework.web.client.RestTemplate;

/**
 * Ingestion bounded context: fetches HTML pages and transforms them into normalized {@link Vacancy} records.
 * Has no persistence dependency; communicates with the Catalog context solely through {@link Vacancy}.
 */
@Component
public class HabrVacancyParser {
    private static final Logger log = LoggerFactory.getLogger(HabrVacancyParser.class);

    private static final String REQUIREMENT_HEADING_REGEX =
            "(?:основные )?требования(?: к кандидату)?|(?:наши )?ожидания(?: от кандидата)?"
                    + "|(?:мы )?(?:ждем|ожидаем) от (?:тебя|вас)|необходимые навыки";

    private static final Pattern COMPILED_REQUIREMENT_HEADING = Pattern.compile(REQUIREMENT_HEADING_REGEX);
    private static final Pattern MULTI_SPACE = Pattern.compile("\\s+");
    private static final HttpEntity<Void> SHARED_REQUEST_ENTITY;

    static {
        HttpHeaders headers = new HttpHeaders();
        headers.setAccept(List.of(MediaType.TEXT_HTML));
        headers.set(HttpHeaders.USER_AGENT, "StudyVacancyParserAPM/1.0");
        SHARED_REQUEST_ENTITY = new HttpEntity<>(HttpHeaders.readOnlyHttpHeaders(headers));
    }

    private final RestTemplate http;
    private final ObjectMapper sharedMapper;
    private final PerformanceProperties properties;
    private final ParsingMetrics metrics;
    private final Tracer tracer;

    public HabrVacancyParser(
            RestTemplate http,
            ObjectMapper sharedMapper,
            PerformanceProperties properties,
            ParsingMetrics metrics,
            Tracer tracer) {
        this.http = http;
        this.sharedMapper = sharedMapper;
        this.properties = properties;
        this.metrics = metrics;
        this.tracer = tracer;
    }

    public ParsedResult fetchAndParse(VacancyLink link) {
        boolean baseline = properties.isBaseline();
        long fetchStart = System.nanoTime();
        byte[] payload = fetchHtml(link, baseline);
        long fetchNanos = System.nanoTime() - fetchStart;
        metrics.recordStageDuration("fetch_html", fetchNanos);

        long domStart = System.nanoTime();
        Document document = parseDom(link, payload, baseline);
        long domNanos = System.nanoTime() - domStart;
        metrics.recordStageDuration("dom_parse", domNanos);

        long extractStart = System.nanoTime();
        Vacancy vacancy = extractFields(link, document, baseline);
        long extractNanos = System.nanoTime() - extractStart;
        metrics.recordStageDuration("extract_fields", extractNanos);

        return new ParsedResult(vacancy, payload.length, fetchNanos, domNanos, extractNanos);
    }

    private byte[] fetchHtml(VacancyLink link, boolean baseline) {
        Span span = tracer.nextSpan().name("vacancy.parse.fetch-html")
                .tag("vacancy.id", link.id())
                .tag("perf.mode", baseline ? "baseline" : "optimized")
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            URI target = link.fetchUri(properties.getSource().getBaseUrl());
            span.tag("http.url", target.toString());
            HttpEntity<Void> entity = baseline ? createFreshHeadersEntity() : SHARED_REQUEST_ENTITY;
            ResponseEntity<byte[]> response = http.exchange(target, HttpMethod.GET, entity, byte[].class);
            if (!response.getStatusCode().is2xxSuccessful() || response.getBody() == null) {
                throw new SourceException("invalid_status", "Хабр Карьера не вернула страницу вакансии");
            }
            span.tag("http.response.bytes", String.valueOf(response.getBody().length));
            return response.getBody();
        } catch (HttpStatusCodeException ex) {
            span.error(ex);
            throw new SourceException("http_" + ex.getStatusCode().value(),
                    "Хабр Карьера вернула HTTP " + ex.getStatusCode().value());
        } catch (RestClientException ex) {
            span.error(ex);
            throw new SourceException("network_error", "Не удалось загрузить страницу Хабр Карьеры");
        } finally {
            span.end();
        }
    }

    private Document parseDom(VacancyLink link, byte[] payload, boolean baseline) {
        Span span = tracer.nextSpan().name("vacancy.parse.dom-parse")
                .tag("vacancy.id", link.id())
                .tag("html.bytes", String.valueOf(payload.length))
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            if (baseline) {
                String rawHtml = new String(payload, StandardCharsets.UTF_8);
                String normalized = Pattern.compile("\\r\\n").matcher(rawHtml).replaceAll("\n");
                String trimmedCopy = new String(normalized.toCharArray());
                return Jsoup.parse(trimmedCopy, link.url());
            }
            try (ByteArrayInputStream stream = new ByteArrayInputStream(payload)) {
                return Jsoup.parse(stream, StandardCharsets.UTF_8.name(), link.url());
            }
        } catch (IOException ex) {
            span.error(ex);
            throw new SourceException("dom_error", "Не удалось разобрать HTML страницы вакансии");
        } finally {
            span.end();
        }
    }

    private Vacancy extractFields(VacancyLink link, Document document, boolean baseline) {
        Span span = tracer.nextSpan().name("vacancy.parse.extract-fields")
                .tag("vacancy.id", link.id())
                .start();
        try (Tracer.SpanInScope ignored = tracer.withSpan(span)) {
            Vacancy vacancy = baseline
                    ? extractBaseline(link, document)
                    : extractOptimized(link, document, sharedMapper);
            span.tag("vacancy.skills.count", String.valueOf(vacancy.skills().size()));
            return vacancy;
        } catch (IOException | DateTimeParseException ex) {
            span.error(ex);
            throw new SourceException("parse_error", "Не удалось разобрать данные вакансии Хабр Карьеры");
        } finally {
            span.end();
        }
    }

    public static Vacancy parseBytesOptimized(VacancyLink link, byte[] payload, ObjectMapper mapper) {
        try (ByteArrayInputStream stream = new ByteArrayInputStream(payload)) {
            Document doc = Jsoup.parse(stream, StandardCharsets.UTF_8.name(), link.url());
            return extractOptimized(link, doc, mapper);
        } catch (IOException | DateTimeParseException ex) {
            throw new SourceException("parse_error", "Ошибка разбора HTML");
        }
    }

    public static Vacancy parseBytesBaseline(VacancyLink link, byte[] payload) {
        try {
            String rawHtml = new String(payload, StandardCharsets.UTF_8);
            String normalized = Pattern.compile("\\r\\n").matcher(rawHtml).replaceAll("\n");
            String copy = new String(normalized.toCharArray());
            Document doc = Jsoup.parse(copy, link.url());
            return extractBaseline(link, doc);
        } catch (IOException | DateTimeParseException ex) {
            throw new SourceException("parse_error", "Ошибка разбора HTML");
        }
    }

    private static Vacancy extractOptimized(VacancyLink link, Document html, ObjectMapper mapper) throws IOException {
        JsonNode posting = findJobPosting(html, mapper);
        String title = readText(posting.path("title"));
        String company = readText(posting.path("hiringOrganization").path("name"));
        String date = readText(posting.path("datePosted"));
        if (title == null || company == null || date == null) {
            throw new SourceException("missing_fields", "На странице отсутствуют основные данные вакансии");
        }

        Element salaryEl = html.selectFirst(".vacancy-header__salary .basic-salary");
        String salary = salaryEl == null ? null : nonBlank(salaryEl.text());
        List<String> skills = extractSkillsOptimized(html);
        String requirements = buildRequirementsOptimized(html, skills);
        String city = extractCitiesOptimized(posting.path("jobLocation"));
        return new Vacancy(link.id(), link.url(), title, company, salary, requirements, city, LocalDate.parse(date), skills);
    }

    private static Vacancy extractBaseline(VacancyLink link, Document html) throws IOException {
        ObjectMapper localMapper = new ObjectMapper();
        JsonNode posting = findJobPosting(html, localMapper);
        String title = readText(posting.path("title"));
        String company = readText(posting.path("hiringOrganization").path("name"));
        String date = readText(posting.path("datePosted"));
        if (title == null || company == null || date == null) {
            throw new SourceException("missing_fields", "На странице отсутствуют основные данные вакансии");
        }

        String salary = nonBlank(html.select(".vacancy-header__salary .basic-salary").text());
        List<String> skills = extractSkillsBaseline(html);
        String requirements = buildRequirementsBaseline(html, skills);
        String city = extractCitiesOptimized(posting.path("jobLocation"));
        return new Vacancy(link.id(), link.url(), title, company, salary, requirements, city, LocalDate.parse(date), skills);
    }

    private static List<String> extractSkillsOptimized(Document html) {
        Set<String> unique = new LinkedHashSet<>();
        for (Element section : html.select(".content-section")) {
            Element h2 = section.selectFirst("h2");
            if (h2 != null && "Требования".equalsIgnoreCase(h2.text())) {
                for (Element chip : section.select(".vacancy-meta .basic-chip")) {
                    String text = chip.text().strip();
                    if (!text.isEmpty()) {
                        unique.add(text);
                    }
                }
                break;
            }
        }
        return List.copyOf(unique);
    }

    private static List<String> extractSkillsBaseline(Document html) {
        List<String> skills = new ArrayList<>();
        for (Element section : html.select(".content-section")) {
            if (section.select("h2").text().equalsIgnoreCase("Требования")) {
                for (String raw : section.select(".vacancy-meta .basic-chip").eachText()) {
                    String cleaned = Pattern.compile("\\s+").matcher(raw.strip()).replaceAll(" ");
                    if (!cleaned.isEmpty() && !skills.contains(cleaned)) {
                        skills.add(cleaned);
                    }
                }
            }
        }
        return skills;
    }

    private static String buildRequirementsOptimized(Document html, List<String> skills) {
        StringBuilder sb = new StringBuilder(256);
        if (!skills.isEmpty()) {
            for (int i = 0; i < skills.size(); i++) {
                if (i > 0) {
                    sb.append(", ");
                }
                sb.append(skills.get(i));
            }
        }
        Element description = html.selectFirst(".vacancy-description__text");
        if (description != null) {
            String details = collectDetailedRequirementsOptimized(description);
            if (!details.isEmpty()) {
                if (!sb.isEmpty()) {
                    sb.append("\n\n");
                }
                sb.append(details);
            }
        }
        return sb.isEmpty() ? null : sb.toString();
    }

    private static String collectDetailedRequirementsOptimized(Element description) {
        List<Element> blocks = new ArrayList<>(16);
        flattenBlocks(description, blocks);
        StringBuilder out = new StringBuilder(256);
        boolean collecting = false;
        for (Element block : blocks) {
            if (isHeading(block)) {
                String heading = normalizeHeading(block.text());
                collecting = COMPILED_REQUIREMENT_HEADING.matcher(heading).matches();
            } else if (collecting && block.is("ul, ol")) {
                for (Element item : block.children()) {
                    if (!out.isEmpty()) {
                        out.append('\n');
                    }
                    out.append("- ").append(MULTI_SPACE.matcher(item.text().strip()).replaceAll(" "));
                }
            } else if (collecting && block.hasText()) {
                if (!out.isEmpty()) {
                    out.append('\n');
                }
                out.append(MULTI_SPACE.matcher(block.text().strip()).replaceAll(" "));
            }
        }
        return out.toString();
    }

    private static String buildRequirementsBaseline(Document html, List<String> skills) {
        String result = "";
        for (int i = 0; i < skills.size(); i++) {
            result = result + (i > 0 ? ", " : "") + skills.get(i);
        }
        Element description = html.selectFirst(".vacancy-description__text");
        if (description != null) {
            List<Element> blocks = new ArrayList<>();
            flattenBlocks(description, blocks);
            String details = "";
            boolean collecting = false;
            for (Element block : blocks) {
                if (isHeading(block)) {
                    String heading = normalizeHeading(block.text());
                    collecting = Pattern.compile(REQUIREMENT_HEADING_REGEX).matcher(heading).matches();
                } else if (collecting && block.is("ul, ol")) {
                    for (Element item : block.children()) {
                        String cleaned = Pattern.compile("\\s+").matcher(item.text().strip()).replaceAll(" ");
                        details = details + (details.isEmpty() ? "" : "\n") + "- " + cleaned;
                    }
                } else if (collecting && block.hasText()) {
                    String cleaned = Pattern.compile("\\s+").matcher(block.text().strip()).replaceAll(" ");
                    details = details + (details.isEmpty() ? "" : "\n") + cleaned;
                }
            }
            if (!details.isEmpty()) {
                result = result.isEmpty() ? details : result + "\n\n" + details;
            }
        }
        return nonBlank(result);
    }

    private static void flattenBlocks(Element parent, List<Element> target) {
        for (Element child : parent.children()) {
            String tag = child.tagName();
            if ("div".equals(tag) || "section".equals(tag)) {
                flattenBlocks(child, target);
            } else {
                target.add(child);
            }
        }
    }

    private static boolean isHeading(Element block) {
        String tag = block.tagName();
        if (tag.length() == 2 && tag.charAt(0) == 'h' && tag.charAt(1) >= '1' && tag.charAt(1) <= '6') {
            return true;
        }
        return "p".equals(tag)
                && block.ownText().isBlank()
                && block.childrenSize() == 1
                && (block.child(0).tagName().equals("strong") || block.child(0).tagName().equals("b"));
    }

    private static String normalizeHeading(String raw) {
        String lower = raw.strip().toLowerCase(Locale.ROOT).replace('ё', 'е');
        return lower.endsWith(":") ? lower.substring(0, lower.length() - 1).strip() : lower;
    }

    private static JsonNode findJobPosting(Document html, ObjectMapper mapper) throws IOException {
        Elements scripts = html.select("script[type=application/ld+json]");
        for (Element script : scripts) {
            JsonNode data = mapper.readTree(script.data());
            if (data != null && "JobPosting".equals(data.path("@type").asText())) {
                return data;
            }
        }
        throw new SourceException("archive_or_missing", "На странице нет данных активной вакансии. Возможно, она в архиве");
    }

    private static String extractCitiesOptimized(JsonNode locations) {
        if (locations == null || locations.isMissingNode() || locations.isNull()) {
            return null;
        }
        Set<String> cities = new LinkedHashSet<>();
        if (locations.isArray()) {
            for (JsonNode place : locations) {
                addCity(place, cities);
            }
        } else {
            addCity(locations, cities);
        }
        return cities.isEmpty() ? null : String.join(", ", cities);
    }

    private static void addCity(JsonNode place, Set<String> target) {
        JsonNode address = place.path("address");
        String city = readText(address.isObject() ? address.path("addressLocality") : address);
        if (city != null) {
            target.add(city);
        }
    }

    private static String readText(JsonNode value) {
        return value.isTextual() ? nonBlank(value.textValue().strip()) : null;
    }

    private static String nonBlank(String value) {
        return value == null || value.isBlank() ? null : value;
    }

    private static HttpEntity<Void> createFreshHeadersEntity() {
        HttpHeaders headers = new HttpHeaders();
        headers.setAccept(List.of(MediaType.TEXT_HTML));
        headers.set(HttpHeaders.USER_AGENT, "StudyVacancyParserAPM/1.0");
        return new HttpEntity<>(headers);
    }

    public void logStageTimings(String vacancyId, ParsedResult result, long dbSaveNanos, long totalNanos) {
        log.info("Parse timings [mode={}] vacancyId={} htmlBytes={} fetchMs={} domMs={} extractMs={} dbSaveMs={} totalMs={}",
                properties.isBaseline() ? "baseline" : "optimized",
                vacancyId,
                result.htmlBytes(),
                toMillis(result.fetchNanos()),
                toMillis(result.domNanos()),
                toMillis(result.extractNanos()),
                toMillis(dbSaveNanos),
                toMillis(totalNanos));
    }

    private static String toMillis(long nanos) {
        return String.format(Locale.ROOT, "%.2f", nanos / 1_000_000.0);
    }

    public record ParsedResult(
            Vacancy vacancy,
            int htmlBytes,
            long fetchNanos,
            long domNanos,
            long extractNanos
    ) {}

    public static class SourceException extends RuntimeException {
        private final String reasonCode;

        public SourceException(String reasonCode, String message) {
            super(message);
            this.reasonCode = reasonCode;
        }

        public String reasonCode() {
            return reasonCode;
        }
    }
}
