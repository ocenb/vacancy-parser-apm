# Парсер вакансий Хабр Карьеры — управление производительностью приложений (Вариант 3)

Итоговое домашнее задание по дисциплине «Управление производительностью приложений», выполненное на базе многопоточного Spring Boot парсера из дисциплины «Теория и практика многопоточности» ([`ocenb/study/multithreading/vacancy-parser`](https://github.com/ocenb/study/tree/main/multithreading/vacancy-parser)).

## Архитектура (Bounded Contexts)

Приложение структурировано как **модульный монолит** по принципам микросервисной архитектуры с чёткими ацикличными границами **Bounded Contexts** и логическим разделением владения таблицами в единой БД H2 (без перекрёстных SQL `JOIN`):

- [`com.example.vacancyparser.ingestion`](src/main/java/com/example/vacancyparser/ingestion/) — **Сбор и парсинг HTML** (`VacancyLink`, `HabrVacancyParser`, `MockHabrController`). Stateless-контекст без доступа к БД; преобразует HTML/JSON-LD в доменную модель `Vacancy`.
- [`com.example.vacancyparser.scheduling`](src/main/java/com/example/vacancyparser/scheduling/) — **Очередь и оркестрация задач** (`ParseJob`, `ParseJobRepository`, `ParseJobService`, `VacancyWorker`, `ParseCommandController`). Логический владелец таблицы `parse_jobs`, пула `ThreadPoolExecutor(8)` + `ArrayBlockingQueue(64)` и HTTP-команд `POST /post`, `POST /parse/sync`, `GET /answer/{id}`.
- [`com.example.vacancyparser.catalog`](src/main/java/com/example/vacancyparser/catalog/) — **Каталог и поиск вакансий** (`Vacancy`, `VacancyCatalogRepository`, `CatalogSeeder`, `VacancyQueryController`). Логический владелец таблиц `vacancies` и `vacancy_skills` и HTTP-чтения `GET /answer`, `GET /diagnostics/explain`.
- [`com.example.vacancyparser.observability`](src/main/java/com/example/vacancyparser/observability/) — **Наблюдаемость и конфигурация** (`ParsingMetrics` на `ConcurrentHashMap` + `AtomicLong`, `PerformanceProperties`).

При выделении контекстов в независимые микросервисы (*Database-per-Service*) локальная ACID-транзакция в `ParseJobService.completeJob` заменяется на событийную согласованность (Kafka + Transactional Outbox / Saga).

## Что реализовано

1. **Spring Boot Actuator, Micrometer, Prometheus и Grafana:**
   - открыты эндпоинты `/actuator/health` (`show-details=always`), `/actuator/info` (метаданные приложения и JVM), `/actuator/metrics` (вкл. `/actuator/metrics/http.server.requests`), `/actuator/threaddump` и `/actuator/prometheus`;
   - кастомные метрики Micrometer: `vacancy_parsing_duration_seconds` (Timer с гистограммой p50/p95/p99), `vacancy_parsing_stage_duration_seconds{stage}`, `vacancy_parsing_success_total`, `vacancy_parsing_errors_total{reason}`, `vacancy_db_records_saved_total`, `vacancy_db_records_current`;
   - дашборд [Grafana](monitoring/grafana/dashboards/vacancy-parser-apm.json) с метриками парсинга, БД, Heap, состояний потоков, GC, загрузки CPU и HTTP RPS.
2. **Профилирование и нагрузочное тестирование (VisualVM/JMX, JFR, Thread/Heap Dumps, JMH, JMeter):**
   - микробенчмарки **JMH 1.37** ([`ParsingBenchmark.java`](src/main/java/com/example/vacancyparser/benchmark/ParsingBenchmark.java)): `baseline` (`for` без оптимизаций), `for`, `Stream` и `parallelStream`;
   - план **Apache JMeter 5.6.3** ([`jmeter/vacancy-parser-load.jmx`](jmeter/vacancy-parser-load.jmx)) на 30 одновременных пользователей по эндпоинтам `/parse/sync`, `/post`, `/answer?city=...`, `/answer?skill=...` с проверкой HTTP-кодов и JSON-полей;
   - живые **Thread Dumps** (`/actuator/threaddump` и `jcmd Thread.print`), **Heap Dumps** (`GC.heap_dump` `.hprof`, `GC.class_histogram`, `GC.heap_info`), CPU-профили **JFR** (`jdk.ExecutionSample`) и JMX (`:9010`) для **VisualVM**.
3. **Анализ памяти и GC:**
   - логирование G1GC (`-Xms256m -Xmx512m -XX:+UseG1GC -Xlog:gc*,gc+heap=info`), измерение частоты сборок, пауз STW, аллокаций по счётчику Prometheus `jvm_gc_memory_allocated_bytes_total` и топ-объектов в куче.
4. **Декларативные транзакции `@Transactional`, устранение деградации и анализ алгоритмической сложности (`baseline` → `optimized`):**
   - **декларативные транзакции:** `@Transactional` и `@Transactional(readOnly = true)` в [`VacancyCatalogRepository`](src/main/java/com/example/vacancyparser/catalog/VacancyCatalogRepository.java), [`ParseJobRepository`](src/main/java/com/example/vacancyparser/scheduling/ParseJobRepository.java) и [`ParseJobService`](src/main/java/com/example/vacancyparser/scheduling/ParseJobService.java) (атомарный rollback проверен автотестом);
   - **N+1 SQL-запросы** → SQL-фильтрация/сортировка/`LIMIT` + пакетная выборка навыков `IN (...)` чанками по 500 (`1` запрос при `N = 0`, ровно `2` при `1 ≤ N ≤ 500`, `1 + ⌈N / 500⌉` при `N > 500`) + `batchUpdate`;
   - **отсутствие индексов** → составные индексы в [`schema-optimized.sql`](src/main/resources/schema-optimized.sql), подтверждено через `EXPLAIN ANALYZE` (вкл. точные запросы нагрузки с `ORDER BY` и `LIMIT`);
   - **частые аллокации и H2 `CLOB`** → общий `ObjectMapper`, `static final Pattern`, `ByteArrayInputStream`, `StringBuilder`, `LinkedHashSet`, замена `CLOB` на неограниченный `VARCHAR` без усечения (строгая эквивалентность с `baseline` проверена на длинных Unicode-строках `15 999 / 16 000 / 16 001`);
   - **грубая синхронизация потоков** → удалён `synchronized`, внедрены `UNIQUE(active_vacancy_id)` + `ConcurrentHashMap` + `ArrayBlockingQueue` + HikariCP;
   - **анализ сложности (Big-O):** разбор критических участков кода по фактическим планам SQL с примерами в [docs/REPORT.md](docs/REPORT.md).
5. **Распределённый трейсинг (OpenTelemetry + Jaeger):**
   - экспорт трасс по OTLP HTTP (`http://127.0.0.1:4318/v1/traces`) в Jaeger v2;
   - сквозной проброс W3C `traceparent` как через инструментированный `RestTemplate` (`RestTemplateBuilder`: `vacancy.parse.fetch-html → http get [CLIENT] → /mock/vacancies/{id} [SERVER]`), так и асинхронно через `parse_jobs.traceparent` (`POST /post → VacancyWorker [CONSUMER] → HTTP CLIENT → /mock`), с корреляцией `traceId`/`spanId` в логах (проверено [`TracingPropagationTest.java`](src/test/java/com/example/vacancyparser/TracingPropagationTest.java)).

## Отчёт и презентация

- **Полный отчёт (Bounded Contexts, Actuator, JVM, VisualVM, Micrometer, Prometheus, Grafana, JMeter, JMH, GC, `@Transactional`, анализ сложности, OpenTelemetry/Jaeger):** [docs/REPORT.md](docs/REPORT.md)
- **Презентация с анализом производительности (14 слайдов):** [docs/presentation.pptx](docs/presentation.pptx)
- **Артефакты замеров (выгрузки Actuator, скриншоты Grafana и Jaeger, таблицы JMeter, результаты JMH, GC-логи, дампы потоков и кучи, верификация `.hprof`, планы EXPLAIN, трассы Jaeger):** [docs/evidence/](docs/evidence/)

## Требования и быстрый запуск

- **JDK 21** (`<java.version>21</java.version>` в [`pom.xml`](pom.xml)) и Maven (либо wrapper `./mvnw` / `.\mvnw.cmd`).
- Каждый режим использует собственный файл БД H2 (`./data/vacancies-${app.performance.mode:optimized}`), поэтому переключение между `baseline` и `optimized` не конфликтует по схеме таблиц.

### 1. Запуск мониторинга и Jaeger (опционально)

```bash
docker compose -f monitoring/docker-compose.yml up -d
```

- Prometheus: `http://127.0.0.1:9090`
- Grafana (анонимный вход): `http://127.0.0.1:3000/d/vacancy-parser-apm`
- Jaeger UI: `http://127.0.0.1:16686`

> **Примечание для Docker:** приложение по умолчанию слушает `127.0.0.1:8080` (`SERVER_ADDRESS=127.0.0.1`). Если Prometheus запущен внутри Docker (`monitoring/prometheus-docker.yml` → `host.docker.internal:8080`), запускайте приложение с `--server.address=0.0.0.0` (или `SERVER_ADDRESS=0.0.0.0`).

### 2. Запуск приложения

По умолчанию приложение стартует в оптимизированном режиме (`app.performance.mode=optimized`) и работает с реальным `https://career.habr.com`:

```bash
./mvnw spring-boot:run
```

На Windows PowerShell:

```powershell
.\mvnw.cmd spring-boot:run
```

### 3. Протокол воспроизведения сравнительного стенда (`baseline` vs `optimized`)

Чтобы каждый прогон выполнялся в одинаковых условиях (на чистой БД с 1 500 предзагруженными вакансиями и чёткой фиксацией границ окна измерений):

```bash
./mvnw -B package

# 1. Очистить файловую БД перед опытом (для baseline замените optimized на baseline)
MODE=optimized
rm -f ./data/vacancies-${MODE}*

# 2. Запустить приложение с фиксированными флагами G1GC, JFR и JMX (:9010 для VisualVM)
java -Xms256m -Xmx512m -XX:+UseG1GC \
  -Xlog:gc*,gc+heap=info:file=target/gc-${MODE}.log:time,uptime,level,tags \
  -XX:StartFlightRecording=filename=target/${MODE}.jfr,settings=profile \
  -Dcom.sun.management.jmxremote \
  -Dcom.sun.management.jmxremote.port=9010 \
  -Dcom.sun.management.jmxremote.authenticate=false \
  -Dcom.sun.management.jmxremote.ssl=false \
  -jar target/vacancy-parser-apm-1.0.0.jar \
  --app.performance.mode=${MODE} \
  --app.mock.enabled=true \
  --app.source.base-url=http://127.0.0.1:8080/mock \
  --app.seed.count=1500 &
APP_PID=$!

# 3. Дождаться готовности и снять планы SQL до нагрузки
until curl -sf http://127.0.0.1:8080/actuator/health | grep -q '"UP"'; do sleep 1; done
curl -sf http://127.0.0.1:8080/diagnostics/explain > target/explain-${MODE}.json

# 4. Прогрев JVM (10 потоков, 8 с) + дренирование очереди (3 с)
jmeter -n -t jmeter/vacancy-parser-load.jmx -l target/warmup-${MODE}.jtl \
  -Jthreads=10 -Jramp=2 -Jduration=8
sleep 3

# 5. Зафиксировать начало серверного окна измерений (process_uptime_seconds и счётчики Prometheus)
curl -sf http://127.0.0.1:8080/actuator/prometheus > target/prom-${MODE}-before.txt

# 6. Основной нагрузочный тест (30 пользователей, 35 с) + живые дампы потоков на 18-й секунде
jmeter -n -t jmeter/vacancy-parser-load.jmx -l target/jmeter-${MODE}.jtl \
  -Jthreads=30 -Jramp=4 -Jduration=35 &
JMETER_PID=$!
sleep 18
jcmd $APP_PID Thread.print > target/thread-dump-${MODE}.txt
curl -sf http://127.0.0.1:8080/actuator/threaddump > target/actuator-threaddump-${MODE}.json
wait $JMETER_PID

# 7. Зафиксировать конец серверного окна измерений, затем снять пост-нагрузочные дампы кучи
curl -sf http://127.0.0.1:8080/actuator/prometheus > target/prom-${MODE}-after.txt
curl -sf http://127.0.0.1:8080/actuator/metrics/http.server.requests > target/actuator-http-${MODE}.json
jcmd $APP_PID GC.class_histogram > target/heap-histo-${MODE}.txt
jcmd $APP_PID GC.heap_dump target/heap-${MODE}.hprof

# 8. Остановить приложение и повторить шаги 1–7 для второго режима (MODE=baseline)
kill $APP_PID

# 9. После обоих прогонов собрать общую сравнительную таблицу JMeter одной командой
python3 jmeter/summarize.py target/jmeter-summary.csv \
  "baseline:target/jmeter-baseline.jtl" \
  "optimized:target/jmeter-optimized.jtl"
```

## Проверка API и Actuator

```bash
# Синхронный парсинг пачки вакансий (метрики + сквозная трасса с HTTP CLIENT -> /mock SERVER в Jaeger)
curl -H "Content-Type: application/json" --data-binary "@examples/vacancies.json" \
  "http://127.0.0.1:8080/parse/sync"

# Асинхронная постановка в очередь ThreadPoolExecutor + @Scheduled (W3C traceparent через parse_jobs)
curl -i -H "Content-Type: application/json" --data-binary "@examples/vacancies.json" \
  "http://127.0.0.1:8080/post"

# Получение вакансий с фильтрацией и сортировкой
curl "http://127.0.0.1:8080/answer?city=%D0%9C%D0%BE%D1%81%D0%BA%D0%B2%D0%B0&sortBy=publishedAt&direction=desc&limit=20"

# Планы выполнения SQL-запросов (EXPLAIN ANALYZE)
curl "http://127.0.0.1:8080/diagnostics/explain"

# Spring Boot Actuator: health, info, HTTP-метрики, thread dump, Prometheus
curl "http://127.0.0.1:8080/actuator/health"
curl "http://127.0.0.1:8080/actuator/info"
curl "http://127.0.0.1:8080/actuator/metrics/http.server.requests"
curl "http://127.0.0.1:8080/actuator/threaddump"
curl "http://127.0.0.1:8080/actuator/prometheus" | grep "^vacancy_"
```

## Запуск автотестов и JMH

```bash
# Юнит- и интеграционные тесты (14 тестов: Actuator, @Transactional rollback, N+1 JDBC-счётчик,
# эквивалентность длинных Unicode-строк, миграция схемы БД, конкурентность, EXPLAIN, W3C-трейсинг sync/async)
./mvnw -B verify

# Бенчмарк JMH (for, Stream, parallelStream, baseline)
./mvnw -B test-compile dependency:build-classpath -Dmdep.outputFile=target/cp.txt
java -Xms256m -Xmx512m -cp "target/classes:$(cat target/cp.txt)" \
  com.example.vacancyparser.benchmark.ParsingBenchmark target/jmh-results.json
```
