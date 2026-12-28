package com.example.vacancyparser.catalog;

import java.time.LocalDate;
import java.util.List;

/**
 * Core domain entity owned by the Vacancy Catalog bounded context.
 */
public record Vacancy(
        String id,
        String url,
        String title,
        String company,
        String salary,
        String requirements,
        String city,
        LocalDate publishedAt,
        List<String> skills
) {
    public Vacancy {
        skills = skills == null ? List.of() : List.copyOf(skills);
    }
}
