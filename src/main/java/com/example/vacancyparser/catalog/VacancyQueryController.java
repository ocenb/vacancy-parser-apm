package com.example.vacancyparser.catalog;

import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Vacancy Catalog bounded context HTTP read API: query/filter vacancies and inspect SQL plans.
 */
@RestController
public class VacancyQueryController {
    private final VacancyCatalogRepository catalogRepository;

    public VacancyQueryController(VacancyCatalogRepository catalogRepository) {
        this.catalogRepository = catalogRepository;
    }

    @GetMapping("/answer")
    public List<Vacancy> answer(
            @RequestParam(defaultValue = "publishedAt") String sortBy,
            @RequestParam(defaultValue = "desc") String direction,
            @RequestParam(required = false) String city,
            @RequestParam(required = false) String skill,
            @RequestParam(defaultValue = "0") int limit) {
        if (limit < 0) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit не может быть отрицательным");
        }
        boolean descending = switch (direction) {
            case "desc" -> true;
            case "asc" -> false;
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "direction должен быть asc или desc");
        };
        if (!"publishedAt".equals(sortBy) && !"title".equals(sortBy) && !"city".equals(sortBy)) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST, "sortBy должен быть publishedAt, title или city");
        }
        return catalogRepository.findVacancies(city, skill, sortBy, descending, limit);
    }

    @GetMapping("/diagnostics/explain")
    public Map<String, String> explain() {
        return catalogRepository.explainPlans();
    }
}
