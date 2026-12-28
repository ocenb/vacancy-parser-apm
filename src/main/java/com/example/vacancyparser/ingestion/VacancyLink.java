package com.example.vacancyparser.ingestion;

import java.net.URI;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Value object owned by the Ingestion bounded context validating Habr Career vacancy URLs.
 */
public record VacancyLink(String id) {
    private static final String HOST = "career.habr.com";
    private static final Pattern PATH = Pattern.compile("/vacancies/([1-9][0-9]{0,19})/?");

    public static VacancyLink parse(String input) {
        if (input == null) {
            throw new IllegalArgumentException("Ожидается HTTPS-ссылка на вакансию Хабр Карьеры");
        }
        URI uri = URI.create(input.strip());
        if (!"https".equalsIgnoreCase(uri.getScheme()) || !HOST.equalsIgnoreCase(uri.getHost())
                || uri.getUserInfo() != null || (uri.getPort() != -1 && uri.getPort() != 443)) {
            throw new IllegalArgumentException("Ожидается HTTPS-ссылка на вакансию Хабр Карьеры");
        }
        Matcher path = PATH.matcher(uri.getRawPath());
        if (!path.matches()) {
            throw new IllegalArgumentException("Ожидается адрес вакансии вида https://career.habr.com/vacancies/123");
        }
        return new VacancyLink(path.group(1));
    }

    public String url() {
        return "https://" + HOST + "/vacancies/" + id;
    }

    public URI fetchUri(String baseUrl) {
        String normalized = baseUrl.endsWith("/") ? baseUrl.substring(0, baseUrl.length() - 1) : baseUrl;
        return URI.create(normalized + "/vacancies/" + id);
    }
}
