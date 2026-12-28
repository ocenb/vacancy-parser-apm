package com.example.vacancyparser.scheduling;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.catalog.VacancyCatalogRepository;
import com.example.vacancyparser.ingestion.HabrVacancyParser;
import com.example.vacancyparser.ingestion.VacancyLink;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/**
 * Scheduling bounded context HTTP command API: async job queueing, sync parsing, and job status lookup.
 */
@RestController
public class ParseCommandController {
    private final ParseJobService jobService;
    private final VacancyWorker worker;
    private final VacancyCatalogRepository catalogRepository;

    public ParseCommandController(
            ParseJobService jobService,
            VacancyWorker worker,
            VacancyCatalogRepository catalogRepository) {
        this.jobService = jobService;
        this.worker = worker;
        this.catalogRepository = catalogRepository;
    }

    @PostMapping("/post")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public List<ParseJob> enqueue(@RequestBody VacancyRequest request) {
        return jobService.enqueue(parseLinks(request));
    }

    @PostMapping("/parse/sync")
    public SyncParseResponse parseSync(@RequestBody VacancyRequest request) {
        List<VacancyLink> links = parseLinks(request);
        List<Vacancy> parsed = new ArrayList<>(links.size());
        List<ParseFailure> failures = new ArrayList<>();
        for (VacancyLink link : links) {
            try {
                parsed.add(worker.parseAndSaveSync(link));
            } catch (HabrVacancyParser.SourceException ex) {
                failures.add(new ParseFailure(link.id(), ex.reasonCode(), ex.getMessage()));
            }
        }
        return new SyncParseResponse(parsed, failures, catalogRepository.countVacancies());
    }

    @GetMapping("/answer/{id}")
    public ParseJob job(@PathVariable UUID id) {
        return jobService.findJob(id).orElseThrow(() ->
                new ResponseStatusException(HttpStatus.NOT_FOUND, "Заявка с таким ID не найдена"));
    }

    private List<VacancyLink> parseLinks(VacancyRequest request) {
        if (request == null || request.urls() == null || request.urls().isEmpty() || request.urls().size() > 20) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Передайте от 1 до 20 ссылок в поле urls");
        }
        try {
            return request.urls().stream().map(VacancyLink::parse).toList();
        } catch (IllegalArgumentException ex) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, ex.getMessage());
        }
    }

    public record VacancyRequest(List<String> urls) {}

    public record ParseFailure(String vacancyId, String reason, String message) {}

    public record SyncParseResponse(List<Vacancy> parsed, List<ParseFailure> failures, long totalDbRecords) {}
}
