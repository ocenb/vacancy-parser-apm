package com.example.vacancyparser.benchmark;

import com.example.vacancyparser.catalog.Vacancy;
import com.example.vacancyparser.ingestion.HabrVacancyParser;
import com.example.vacancyparser.ingestion.MockHabrController;
import com.example.vacancyparser.ingestion.VacancyLink;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;
import org.openjdk.jmh.results.format.ResultFormatType;
import org.openjdk.jmh.runner.Runner;
import org.openjdk.jmh.runner.RunnerException;
import org.openjdk.jmh.runner.options.Options;
import org.openjdk.jmh.runner.options.OptionsBuilder;

@BenchmarkMode({Mode.Throughput, Mode.AverageTime})
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 2, time = 2, timeUnit = TimeUnit.SECONDS)
@Measurement(iterations = 5, time = 2, timeUnit = TimeUnit.SECONDS)
@Fork(1)
@State(Scope.Benchmark)
public class ParsingBenchmark {

    @Param({"50"})
    public int batchSize;

    private List<SamplePage> pages;
    private ObjectMapper sharedMapper;

    @Setup(Level.Trial)
    public void setup() {
        sharedMapper = new ObjectMapper();
        pages = new ArrayList<>(batchSize);
        for (int i = 0; i < batchSize; i++) {
            long id = 300_000L + i;
            VacancyLink link = new VacancyLink(String.valueOf(id));
            byte[] html = MockHabrController.renderVacancyHtml(id).getBytes(StandardCharsets.UTF_8);
            pages.add(new SamplePage(link, html));
        }
    }

    @Benchmark
    public void baselineUnoptimizedForLoop(Blackhole bh) {
        List<Vacancy> results = new ArrayList<>(pages.size());
        for (SamplePage page : pages) {
            results.add(HabrVacancyParser.parseBytesBaseline(page.link(), page.html()));
        }
        bh.consume(results);
    }

    @Benchmark
    public void optimizedForLoop(Blackhole bh) {
        List<Vacancy> results = new ArrayList<>(pages.size());
        for (SamplePage page : pages) {
            results.add(HabrVacancyParser.parseBytesOptimized(page.link(), page.html(), sharedMapper));
        }
        bh.consume(results);
    }

    @Benchmark
    public void optimizedSequentialStream(Blackhole bh) {
        List<Vacancy> results = pages.stream()
                .map(page -> HabrVacancyParser.parseBytesOptimized(page.link(), page.html(), sharedMapper))
                .toList();
        bh.consume(results);
    }

    @Benchmark
    public void optimizedParallelStream(Blackhole bh) {
        List<Vacancy> results = pages.parallelStream()
                .map(page -> HabrVacancyParser.parseBytesOptimized(page.link(), page.html(), sharedMapper))
                .toList();
        bh.consume(results);
    }

    public static void main(String[] args) throws RunnerException {
        String outputPath = args.length > 0 ? args[0] : "docs/evidence/jmh-results.json";
        Options options = new OptionsBuilder()
                .include(ParsingBenchmark.class.getSimpleName())
                .resultFormat(ResultFormatType.JSON)
                .result(outputPath)
                .build();
        new Runner(options).run();
    }

    private record SamplePage(VacancyLink link, byte[] html) {}
}
