package com.example.vacancyparser.catalog;

import com.example.vacancyparser.observability.ParsingMetrics;
import com.example.vacancyparser.observability.PerformanceProperties;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.stereotype.Component;

/**
 * Seeds the vacancy catalog on startup through the Spring {@code @Transactional} proxy
 * and initializes the live DB record gauge.
 */
@Component
public class CatalogSeeder implements ApplicationRunner {
    private final VacancyCatalogRepository catalogRepository;
    private final PerformanceProperties properties;
    private final ParsingMetrics metrics;

    public CatalogSeeder(
            VacancyCatalogRepository catalogRepository,
            PerformanceProperties properties,
            ParsingMetrics metrics) {
        this.catalogRepository = catalogRepository;
        this.properties = properties;
        this.metrics = metrics;
    }

    @Override
    public void run(ApplicationArguments args) {
        int seedCount = properties.getSeed().getCount();
        if (seedCount > 0 && catalogRepository.countVacancies() < seedCount) {
            catalogRepository.seedCatalog(seedCount);
        }
        metrics.setCurrentDbRecords(catalogRepository.countVacancies());
    }
}
