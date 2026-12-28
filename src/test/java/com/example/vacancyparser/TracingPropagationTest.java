package com.example.vacancyparser;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.example.vacancyparser.observability.PerformanceProperties;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import io.opentelemetry.sdk.trace.ReadWriteSpan;
import io.opentelemetry.sdk.trace.ReadableSpan;
import io.opentelemetry.sdk.trace.SpanProcessor;
import io.opentelemetry.sdk.trace.data.SpanData;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.actuate.observability.AutoConfigureObservability;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.context.annotation.Bean;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;

@SpringBootTest(
        webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
        properties = {
                "spring.datasource.url=jdbc:h2:mem:vacancy-tracing-prop;DB_CLOSE_DELAY=-1",
                "app.performance.mode=optimized",
                "app.mock.enabled=true",
                "management.tracing.sampling.probability=1.0",
                "management.otlp.tracing.export.enabled=false"
        })
@AutoConfigureObservability
class TracingPropagationTest {

    @TestConfiguration
    static class RecordingProcessorConfig {
        @Bean
        RecordingSpanProcessor recordingSpanProcessor() {
            return new RecordingSpanProcessor();
        }
    }

    static class RecordingSpanProcessor implements SpanProcessor {
        final CopyOnWriteArrayList<SpanData> spans = new CopyOnWriteArrayList<>();

        @Override
        public void onStart(Context parentContext, ReadWriteSpan span) {
        }

        @Override
        public boolean isStartRequired() {
            return false;
        }

        @Override
        public void onEnd(ReadableSpan span) {
            spans.add(span.toSpanData());
        }

        @Override
        public boolean isEndRequired() {
            return true;
        }
    }

    @LocalServerPort int port;
    @Autowired TestRestTemplate client;
    @Autowired PerformanceProperties properties;
    @Autowired RecordingSpanProcessor exporter;
    @Autowired ObjectMapper json;

    @BeforeEach
    void configureMockBaseUrl() {
        properties.getSource().setBaseUrl("http://127.0.0.1:" + port + "/mock");
        exporter.spans.clear();
    }

    @Test
    void syncParsingPropagatesW3cTraceContextAcrossHttpClientToMockEndpoint() {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> resp = client.postForEntity(
                "/parse/sync",
                new HttpEntity<>("{\"urls\":[\"https://career.habr.com/vacancies/910001\"]}", headers),
                String.class);
        assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            SpanData root = exporter.spans.stream()
                    .filter(s -> "http post /parse/sync".equals(s.getName()))
                    .findFirst()
                    .orElse(null);
            assertThat(root).isNotNull();

            List<SpanData> traceSpans = exporter.spans.stream()
                    .filter(s -> s.getTraceId().equals(root.getTraceId()))
                    .toList();

            assertThat(traceSpans).extracting(SpanData::getName).contains(
                    "http post /parse/sync",
                    "vacancy.parse",
                    "vacancy.parse.fetch-html",
                    "vacancy.parse.dom-parse",
                    "vacancy.parse.extract-fields",
                    "vacancy.parse.db-save");

            SpanData fetchSpan = traceSpans.stream()
                    .filter(s -> "vacancy.parse.fetch-html".equals(s.getName()))
                    .findFirst()
                    .orElse(null);
            assertThat(fetchSpan).isNotNull();

            SpanData httpClientSpan = traceSpans.stream()
                    .filter(s -> s.getKind() == SpanKind.CLIENT && s.getParentSpanId().equals(fetchSpan.getSpanId()))
                    .findFirst()
                    .orElse(null);
            SpanData mockServerSpan = traceSpans.stream()
                    .filter(s -> s.getKind() == SpanKind.SERVER && s.getName().contains("/mock/vacancies"))
                    .findFirst()
                    .orElse(null);

            assertThat(httpClientSpan).as("RestTemplate must emit CLIENT span under fetch-html").isNotNull();
            assertThat(mockServerSpan).as("/mock endpoint must receive traceparent and join the same trace").isNotNull();
            assertThat(mockServerSpan.getParentSpanId()).isEqualTo(httpClientSpan.getSpanId());
        });
    }

    @Test
    void asyncPostPropagatesTraceContextThroughParseJobsQueueToWorkerAndMockHttp() throws Exception {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        ResponseEntity<String> postResp = client.postForEntity(
                "/post",
                new HttpEntity<>("{\"urls\":[\"https://career.habr.com/vacancies/910002\"]}", headers),
                String.class);
        assertThat(postResp.getStatusCode()).isEqualTo(HttpStatus.ACCEPTED);

        JsonNode jobs = json.readTree(postResp.getBody());
        String jobId = jobs.get(0).path("id").asText();
        assertThat(jobs.get(0).has("traceparent")).as("Internal traceparent must not leak into public JSON").isFalse();

        await().atMost(Duration.ofSeconds(8)).untilAsserted(() -> {
            ResponseEntity<String> statusResp = client.getForEntity("/answer/{id}", String.class, jobId);
            assertThat(statusResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(json.readTree(statusResp.getBody()).path("status").asText()).isEqualTo("SUCCEEDED");
        });

        await().atMost(Duration.ofSeconds(5)).untilAsserted(() -> {
            SpanData postRoot = exporter.spans.stream()
                    .filter(s -> "http post /post".equals(s.getName()))
                    .findFirst()
                    .orElse(null);
            assertThat(postRoot).isNotNull();

            List<SpanData> traceSpans = exporter.spans.stream()
                    .filter(s -> s.getTraceId().equals(postRoot.getTraceId()))
                    .toList();

            SpanData asyncParse = traceSpans.stream()
                    .filter(s -> "vacancy.parse".equals(s.getName()))
                    .findFirst()
                    .orElse(null);
            assertThat(asyncParse).as("Async worker span must continue POST /post traceId").isNotNull();
            assertThat(asyncParse.getParentSpanId()).isEqualTo(postRoot.getSpanId());

            SpanData fetchSpan = traceSpans.stream()
                    .filter(s -> "vacancy.parse.fetch-html".equals(s.getName()))
                    .findFirst()
                    .orElse(null);
            assertThat(fetchSpan).isNotNull();

            SpanData httpClientSpan = traceSpans.stream()
                    .filter(s -> s.getKind() == SpanKind.CLIENT && s.getParentSpanId().equals(fetchSpan.getSpanId()))
                    .findFirst()
                    .orElse(null);
            SpanData mockServerSpan = traceSpans.stream()
                    .filter(s -> s.getKind() == SpanKind.SERVER && s.getName().contains("/mock/vacancies"))
                    .findFirst()
                    .orElse(null);

            assertThat(httpClientSpan).as("Async RestTemplate must emit CLIENT span under fetch-html").isNotNull();
            assertThat(mockServerSpan).as("/mock endpoint must join the async POST /post trace").isNotNull();
            assertThat(mockServerSpan.getParentSpanId()).isEqualTo(httpClientSpan.getSpanId());
            assertThat(traceSpans).extracting(SpanData::getName).contains(
                    "http post /post",
                    "vacancy.parse",
                    "vacancy.parse.fetch-html",
                    "vacancy.parse.dom-parse",
                    "vacancy.parse.extract-fields",
                    "vacancy.parse.db-save");
        });
    }
}
