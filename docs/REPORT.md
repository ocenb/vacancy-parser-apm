# Отчёт по итоговому домашнему заданию: управление производительностью парсера вакансий (Вариант 3)

## 1. Архитектура (Bounded Contexts) и методика стенда

Работа выполнена на базе многопоточного Spring Boot приложения из дисциплины «Теория и практика многопоточности» ([`ocenb/study/multithreading/vacancy-parser`](https://github.com/ocenb/study/tree/main/multithreading/vacancy-parser)) — парсера вакансий Хабр Карьеры (Вариант 3).

### Применение принципов микросервисной архитектуры и выделение Bounded Contexts
Исходный сервис структурирован как **модульный монолит** по принципам DDD и микросервисной архитектуры — выделены **4 ограниченных контекста (Bounded Contexts)** со строго ацикличным графом зависимостей и **логическим разделением владения таблицами** (без перекрёстных SQL `JOIN` между контекстами):

```mermaid
flowchart LR
    subgraph Scheduling["Scheduling Context (логический владелец parse_jobs)"]
        Cmd["ParseCommandController\nPOST /post, /parse/sync, GET /answer/{id}"]
        Worker["VacancyWorker\nThreadPoolExecutor(8) + ArrayBlockingQueue(64)"]
        JobSvc["ParseJobService (@Transactional)"]
        JobRepo["ParseJobRepository (@Transactional)"]
        Cmd --> JobSvc
        Cmd --> Worker
        Worker --> JobSvc
        JobSvc --> JobRepo
    end

    subgraph Ingestion["Ingestion Context (stateless)"]
        Parser["HabrVacancyParser\nJsoup DOM + JSON-LD"]
        Link["VacancyLink"]
        Mock["MockHabrController (стенд)"]
    end

    subgraph Catalog["Catalog Context (логический владелец vacancies, vacancy_skills)"]
        Query["VacancyQueryController\nGET /answer, /diagnostics/explain"]
        CatRepo["VacancyCatalogRepository (@Transactional)"]
        Seeder["CatalogSeeder"]
        Vac["Vacancy (Published Language)"]
        Query --> CatRepo
        Seeder --> CatRepo
    end

    subgraph Observability["Observability Context"]
        Metrics["ParsingMetrics\n(ConcurrentHashMap + AtomicLong)"]
        Props["PerformanceProperties"]
    end

    Worker --> Parser
    JobSvc --> CatRepo
    Worker --> CatRepo
    Parser -.-> Vac
    Scheduling --> Observability
    Ingestion --> Observability
    Catalog --> Observability
```

| Bounded Context | Пакет | Логическое владение данными | Ответственность и границы |
| --- | --- | --- | --- |
| **Ingestion** | [`com.example.vacancyparser.ingestion`](../src/main/java/com/example/vacancyparser/ingestion/) | Нет собственной БД (stateless) | Валидация URL (`VacancyLink`), загрузка HTML и CPU-интенсивный разбор DOM/JSON-LD (`HabrVacancyParser`). Не зависит от `catalog`-репозитория и `scheduling`, отдаёт только иммутабельную запись `Vacancy`. |
| **Scheduling** | [`com.example.vacancyparser.scheduling`](../src/main/java/com/example/vacancyparser/scheduling/) | Таблица `parse_jobs` | Приём команд (`POST /post`, `POST /parse/sync`, `GET /answer/{id}`), идемпотентная дедупликация заявок (`active_vacancy_id`), сохранение W3C `traceparent`, пул рабочих потоков `ThreadPoolExecutor(8)` + `ArrayBlockingQueue(64)`, планировщик `@Scheduled` и жизненный цикл задач (`QUEUED → RUNNING → SUCCEEDED/FAILED`). |
| **Catalog** | [`com.example.vacancyparser.catalog`](../src/main/java/com/example/vacancyparser/catalog/) | Таблицы `vacancies`, `vacancy_skills` | Транзакционное сохранение вакансий и навыков, индексный поиск/фильтрация/сортировка (`GET /answer`), диагностика `EXPLAIN ANALYZE` (`GET /diagnostics/explain`). Не зависит от `ingestion` и `scheduling`. |
| **Observability** | [`com.example.vacancyparser.observability`](../src/main/java/com/example/vacancyparser/observability/) | Нет БД | Кастомные метрики Micrometer/Prometheus (`ParsingMetrics`) и конфигурация режимов (`PerformanceProperties`). |

**Текущая модель данных и путь к физическому разделению сервисов:** в текущей реализации модульного монолита все таблицы размещены в единой БД H2, а завершение асинхронной задачи в [`ParseJobService.completeJob`](../src/main/java/com/example/vacancyparser/scheduling/ParseJobService.java) объединяет запись в `vacancies`/`vacancy_skills` и перевод статуса в `parse_jobs` в одну локальную ACID-транзакцию `@Transactional`. Отсутствие перекрёстных SQL `JOIN` и ацикличность пакетов упрощают последующее выделение независимых сервисов (`ingestion-worker`, `job-orchestrator`, `vacancy-catalog-service`, паттерн *Database-per-Service*), однако при таком переходе потребуется изменить модель согласованности с локальной ACID-транзакции на **eventual consistency** — заменить прямой вызов `ParseJobService → VacancyCatalogRepository` на событийный обмен (Kafka + Transactional Outbox / Saga и идемпотентный обработчик).

### Технологический стек и методика стенда
- **JDK:** Eclipse Temurin OpenJDK 21.0.13.1 LTS (64-Bit Server VM, G1GC).
- **Приложение:** Spring Boot 3.5.9, Spring Web, Spring JDBC + декларативные `@Transactional`, HikariCP (пул 16 соединений), H2 (файловая БД, отдельный файл `./data/vacancies-${app.performance.mode}` на режим), Jsoup 1.18.3.
- **Метрики и диагностика:** Spring Boot Actuator (`health`, `info`, `metrics`, `threaddump`, `prometheus`), Micrometer + `micrometer-registry-prometheus`, Prometheus 3.5.0 (scrape `2s`), Grafana 12.1.1.
- **Профилирование и бенчмарки:** JMH 1.37, Apache JMeter 5.6.3, `jcmd` (`Thread.print`, `GC.class_histogram`, `GC.heap_info`, `GC.heap_dump`), Java Flight Recorder (JFR `profile`), JMX (`:9010`) для VisualVM.
- **Трейсинг:** `micrometer-tracing-bridge-otel`, `opentelemetry-exporter-otlp` (OTLP HTTP `127.0.0.1:4318`), инструментированный `RestTemplate` (`RestTemplateBuilder`), W3C `traceparent` через `parse_jobs`, Jaeger v2.23.0 (UI `16686`).

Для честного сравнения «до» и «после» предусмотрен переключатель `app.performance.mode` (`baseline` vs `optimized`). Оба режима возвращают **строго идентичный результат** `GET /answer`, включая граничные длинные тексты требований с Unicode длиной `15 999`, `16 000` и `16 001` символов без усечения (проверено автотестом [`ModeEquivalenceAndConcurrencyTest.java`](../src/test/java/com/example/vacancyparser/ModeEquivalenceAndConcurrencyTest.java)), стартуют на чистой предзагруженной БД из **1 500 вакансий** и **9 000 записей навыков** (`vacancy_skills`) и используют локальный HTML-источник (`app.mock.enabled=true`, ~11–16 КБ на страницу; ID `*99` возвращают HTTP 404).

**Разделение временных окон измерений:**
- **Настроенная длительность планировщика JMeter (`-Jduration=35`):** `35 с` (после прогрева `8 с` на 10 потоках и `3 с` дренирования).
- **Фактическое клиентское окно JTL** (разница между стартом первого и завершением последнего сэмпла в [`jmeter-baseline.jtl.gz`](evidence/jmeter-baseline.jtl.gz) и [`jmeter-optimized.jtl.gz`](evidence/jmeter-optimized.jtl.gz)): **`37,90 с`** (`37,899 с`, хвост из-за 15-секундных таймаутов) в `baseline` и **`34,91 с`** (`34,914 с`) в `optimized`. Именно это окно служит знаменателем для клиентского RPS в JMeter.
- **Серверное окно между снимками Prometheus** (разница `process_uptime_seconds` между файлами `before-load` и `after-load`): **`40,31 с`** (`40,308 с`, `+2,41 с` к JTL на запуск/остановку процесса JMeter и HTTP-снимки) в `baseline` и **`37,49 с`** (`37,488 с`, `+2,57 с` к JTL) в `optimized`. Именно по этому интервалу вычисляются дельты счётчиков Prometheus и отфильтрованы события G1GC.

---

## 2. Spring Boot Actuator, JVM, VisualVM, Micrometer и Prometheus (Шаг 1)

### 2.1. Spring Boot Actuator: `health`, `info`, `metrics`, `threaddump` и `http.server.requests`
В [`application.properties`](../src/main/resources/application.properties) подключены и проверены автотестом [`VacancyPerformanceModesTest.java`](../src/test/java/com/example/vacancyparser/VacancyPerformanceModesTest.java) все ключевые диагностические эндпоинты:

```properties
management.endpoints.web.exposure.include=health,info,metrics,prometheus,threaddump
management.endpoint.health.show-details=always
management.info.env.enabled=true
management.info.java.enabled=true
management.metrics.distribution.percentiles-histogram.http.server.requests=true
```

Реальные выгрузки эндпоинтов сохранены в [`docs/evidence/`](evidence/):
- **`/actuator/health`** ([`actuator-health.json`](evidence/actuator-health.json)): возвращает `status: "UP"` с детализацией компонентов `db` (`H2`, `validationQuery: "isValid()"`), `diskSpace`, `ping`, `ssl`.
- **`/actuator/info`** ([`actuator-info.json`](evidence/actuator-info.json)): публикует метаданные приложения (`app.name = "Vacancy Parser APM"`, `version = "1.0.0"`, `variant = "3"`) и точные параметры рантайма (`Eclipse Adoptium Temurin-21.0.13.1+2`, OpenJDK 64-Bit Server VM).
- **`/actuator/metrics/http.server.requests`** ([`actuator-http-requests-baseline.json`](evidence/actuator-http-requests-baseline.json) vs [`actuator-http-requests-optimized.json`](evidence/actuator-http-requests-optimized.json), сняты сразу по завершении основного нагрузочного теста, включают прогрев, нагрузку, внутренние `/mock` и scrape-запросы):
  - **`baseline`:** `COUNT = 616`, `TOTAL_TIME = 1 567,30 с` (среднее время HTTP-запроса **`2 544,3 мс`**), `MAX = 35,50 с` (**`35 502 мс`** — очередь потоков на `synchronized`-блокировках).
  - **`optimized`:** `COUNT = 33 618` (**×54,6 больше HTTP-запросов**), `TOTAL_TIME = 96,30 с` (среднее время **`2,86 мс`** — **×889 быстрее**), `MAX = 0,185 с` (**`185,1 мс`** — **×192 ниже**).
- **`/actuator/threaddump`** ([`actuator-threaddump-baseline.json`](evidence/actuator-threaddump-baseline.json) vs [`actuator-threaddump-optimized.json`](evidence/actuator-threaddump-optimized.json), сняты в пике нагрузки JMeter на 18-й секунде):
  - **`baseline`:** из `85` потоков в JSON-дампе **`34` потока находились в `threadState: "BLOCKED"`** на **двух** мониторах:
    - **`32` потока** ждали `lockName: "java.lang.Object@37f1064"` (`baselineParseLock` в `VacancyWorker`: `26` HTTP-потоков в `parseAndSaveSync` и `6` воркеров в `processAsyncJob`);
    - **`2` потока** ждали `lockName: "java.lang.Object@4a316c8e"` (`baselineCatalogLock` в `VacancyCatalogRepository`: `1` в `saveVacancy` и `1` в `findVacancies`).
  - **`optimized`:** из `85` потоков **`0` потоков в `BLOCKED`** (`17 RUNNABLE`, `17 WAITING`, `51 TIMED_WAITING`).

### 2.2. Настройка JVM и VisualVM
Приложение запускалось с фиксированными флагами JVM:

```bash
java \
  -Xms256m -Xmx512m \
  -XX:+UseG1GC \
  -Xlog:gc*,gc+heap=info:file=docs/evidence/gc-optimized.log:time,uptime,level,tags \
  -XX:StartFlightRecording=filename=target/exp-run/optimized.jfr,settings=profile \
  -Dcom.sun.management.jmxremote \
  -Dcom.sun.management.jmxremote.port=9010 \
  -Dcom.sun.management.jmxremote.authenticate=false \
  -Dcom.sun.management.jmxremote.ssl=false \
  -jar target/vacancy-parser-apm-1.0.0.jar
```

- `-Xms256m -Xmx512m -XX:+UseG1GC` — фиксированный диапазон кучи и G1GC для воспроизводимого анализа пауз и удержания памяти.
- `-Xlog:gc*,gc+heap=info:...` — детальные GC-логи с `uptime`, типом паузы (`Young`, `Remark`, `Cleanup`, `Full`), объёмом кучи до/после и длительностью STW.
- `-Dcom.sun.management.jmxremote.port=9010` — JMX-порт для интерактивного подключения **VisualVM** (`File → Add JMX Connection → 127.0.0.1:9010`, вкладки **Monitor**, **Threads**, **Sampler**). Для воспроизводимого сбора артефактов в [`docs/evidence/`](evidence/) использовались те же механизмы HotSpot JVM через `/actuator/threaddump`, `jcmd` (`Thread.print`, `GC.class_histogram`, `GC.heap_info`, `GC.heap_dump` в формат `.hprof` для VisualVM / Eclipse MAT) и JFR (`jdk.ExecutionSample`).

### 2.3. Настройка Micrometer, Prometheus и Grafana
В [`ParsingMetrics.java`](../src/main/java/com/example/vacancyparser/observability/ParsingMetrics.java) настроены кастомные метрики:
- **Таймер парсинга:** `vacancy_parsing_duration_seconds` (`Timer` с `publishPercentileHistogram()`) — оценки квантилей `p50`/`p95`/`p99` через `histogram_quantile()`.
- **Таймеры по этапам:** `vacancy_parsing_stage_duration_seconds{stage="fetch_html|dom_parse|extract_fields|db_save", mode}` (кэшируются в `ConcurrentHashMap<String, Timer>`).
- **Счётчики успехов и ошибок:** `vacancy_parsing_success_total{mode}` и `vacancy_parsing_errors_total{reason, mode}` (кэшируются в `ConcurrentHashMap<String, Counter>`).
- **Метрики БД:** `vacancy_db_records_saved_total{mode}` и `vacancy_db_records_current{mode}` (`AtomicLong` `Gauge`).
- **Снимки Prometheus:** Prometheus опрашивает `/actuator/prometheus` каждые `2 с` ([`monitoring/prometheus.yml`](../monitoring/prometheus.yml)). Снимки до и сразу после прогона JMeter (серверное окно **`40,31 с`** для `baseline` и **`37,49 с`** для `optimized` по `process_uptime_seconds`) сохранены в [`prometheus-baseline-before-load.txt`](evidence/prometheus-baseline-before-load.txt) / [`prometheus-baseline-after-load.txt`](evidence/prometheus-baseline-after-load.txt) и [`prometheus-optimized-before-load.txt`](evidence/prometheus-optimized-before-load.txt) / [`prometheus-optimized-after-load.txt`](evidence/prometheus-optimized-after-load.txt), а статистика временных рядов Grafana — в [`prometheus-grafana-stats.json`](evidence/prometheus-grafana-stats.json).

### 2.4. Графики дашборда Grafana
Реальные скриншоты дашборда [`vacancy-parser-apm.json`](../monitoring/grafana/dashboards/vacancy-parser-apm.json) (`22:33:03–22:35:39`: левая волна — `baseline`, правая — `optimized`):

![Grafana: метрики парсинга, длительности этапов и записей в H2](evidence/grafana-parsing-dashboard.png)

- **Скорость успешного парсинга:** за серверное окно снимков Prometheus выросла с **5,36 ops/s** (`216` вакансий / `40,31 с`; пик на графике `11,9 ops/s`) в `baseline` до **352,1 ops/s** (`13 198` вакансий / `37,49 с`; пик **`405 ops/s`**) в `optimized`.
- **Ошибки источника:** в `optimized` счётчик `vacancy_parsing_errors_total{reason="http_404"}` зафиксировал **133** ожидаемых 404 (пик `4,08 ops/s`) на URL с суффиксом `99`.
- **Длительность парсинга (`vacancy_parsing_duration_seconds`):** **оценка `p95` по гистограмме Prometheus** (линейная интерполяция между бакетами `histogram_quantile`) за серверное окно упала с **733,7 мс** (оценка `p50 = 4,05 мс`, пик `p95` на графике `8,45 с`) до **7,58 мс** (оценка `p50 = 1,78 мс`, `Mean p95` на графике `12,5 мс`). Среднее время этапа `db_save` упало с **171,9 мс** (пик `p95` `8,45 с`) до **0,363 мс** (**×474**).
- **Записи в H2:** за серверное окно `vacancy_db_records_current` вырос в `baseline` с `1 533` до **`1 635`** (финал `1 638`, всего `272` сохранения), а в `optimized` — с `2 143` до **`10 237`** (финал **`10 409`**, всего `14,3 тыс.` сохранений, из них `13 198` в основном окне).

![Grafana: память JVM Heap, потоки по состояниям, GC, CPU и HTTP RPS](evidence/grafana-jvm-dashboard.png)

- **Потоки JVM во времени:** пик заблокированных потоков `blocked` в `baseline` достигал **66**; в `optimized` линия `blocked` держится строго на **0**.
- **Загрузка CPU (`process_cpu_usage`):** в `baseline` процесс JVM простаивал на **~10% CPU** из-за очередей на мониторах; в `optimized` снятие блокировок позволило утилизировать CPU до **38,0%** под полезный парсинг и индексные запросы.
- **Память JVM Heap:** устойчивая пилообразная кривая — **признаков утечки памяти на исследованном интервале не обнаружено** (`Heap Used` `49–220 МБ`, `Heap Committed` `256–257 МБ` в окне нагрузки, `258 МБ` максимум за весь прогон при `-Xmx512m`).
- **HTTP RPS:** рост пропускной способности с единиц req/s до **281 req/s** на `/answer`, **140 req/s** на `/parse/sync` и **141 req/s** на `/post`.

---

## 3. Профилирование, JMH и нагрузочное тестирование JMeter (Шаг 2)

### 3.1. Бенчмаркинг JMH (`for`, `Stream`, `parallelStream`)
Класс [`ParsingBenchmark.java`](../src/main/java/com/example/vacancyparser/benchmark/ParsingBenchmark.java) измеряет разбор пачки из **50 HTML-страниц** Хабр Карьеры (`Throughput` и `AverageTime`, `Warmup=2×2s`, `Measurement=5×2s`, `Fork=1`). Исходные результаты: [`jmh-results.json`](evidence/jmh-results.json), [`jmh-output.txt`](evidence/jmh-output.txt).

| Реализация | Пропускная способность (`ops/ms` на батч 50) | Вакансий/с | Среднее время батча (`ms/op`) | Ускорение к `baseline` (`thrpt` / `avgt`) |
| --- | ---: | ---: | ---: | ---: |
| `baselineUnoptimizedForLoop` (`new ObjectMapper`, `Pattern.compile`, `String +=`) | `0,093 ± 0,006` | ~4 650 | `11,295 ± 1,330` мс (`11,30` мс) | 1,00× / 1,00× |
| `optimizedForLoop` (общий `ObjectMapper`, `static Pattern`, `StringBuilder`, `InputStream`) | `0,119 ± 0,013` | ~5 950 | `8,534 ± 1,568` мс (`8,53` мс) | 1,28× / 1,32× |
| `optimizedSequentialStream` (`pages.stream().map(...).toList()`) | `0,108 ± 0,040` | ~5 400 | `8,790 ± 1,956` мс (`8,79` мс) | 1,16× / 1,29× |
| `optimizedParallelStream` (`pages.parallelStream().map(...).toList()`) | **`0,351 ± 0,058`** | **~17 550** | **`2,744 ± 0,277` мс (`2,74` мс)** | **3,77× / 4,12×** |

![Результаты бенчмарков JMH](evidence/chart-jmh.png)

**Вывод по JMH:**
- Устранение лишних аллокаций (`ObjectMapper`, `Pattern.compile`, копии `String`/`char[]`, `List.contains`) ускорило однопоточный цикл `for` на **+28–32%** (`11,295 → 8,534 мс`).
- Оптимизированные последовательные `for` (`8,534 мс`) и `Stream` (`8,790 мс`) близки в пределах доверительного интервала — основное время занимает построение DOM в Jsoup и разбор JSON-LD.
- `parallelStream()` на CPU-интенсивной пачке из 50 документов даёт ускорение **×3,11** относительно оптимизированного `for` (`8,534 → 2,744 мс`) и **×4,12** относительно `baseline` по среднему времени (**×3,77** по пропускной способности).

### 3.2. Нагрузочное тестирование Apache JMeter
План [`jmeter/vacancy-parser-load.jmx`](../jmeter/vacancy-parser-load.jmx) моделирует **30 одновременных пользователей** (`ramp=4 с`, прогрев `8 с` на 10 потоках + `3 с` дренирование, настройка планировщика `-Jduration=35 с`, пауза `30–70 мс`, response timeout `15 с`) с проверкой HTTP-кодов и JSON-полей (`ResponseAssertion`) на каждом запросе. Фактическая длительность клиентского окна JTL составила **`37,90 с`** (`37,899 с`, задержка завершения из-за 15-секундных таймаутов) в `baseline` и **`34,91 с`** (`34,914 с`) в `optimized`. Сводка: [`jmeter-summary.csv`](evidence/jmeter-summary.csv), сырые логи: [`jmeter-baseline.jtl.gz`](evidence/jmeter-baseline.jtl.gz), [`jmeter-optimized.jtl.gz`](evidence/jmeter-optimized.jtl.gz).

| Эндпоинт | Запросов (до → после) | RPS по JTL (до → после) | Прирост RPS | Avg, мс (до → после) | p50, мс (до → после) | p95, мс (до → после) | p99, мс (до → после) | Max, мс (до → после) | HTTP-ошибки JMeter |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `POST /parse/sync` | 82 → 4 508 | 2,16 → 129,12 | **×59,8** | 9 985,6 → 5,25 | 11 342 → 4 | 15 016 → 12 | 15 018 → 35 | 15 018 → 75 | 42,68% / 0,0% |
| `GET /answer?city=Москва` | 58 → 4 499 | 1,53 → 128,86 | **×84,2** | 1 551,2 → 2,50 | 777 → 2 | 6 361 → 6 | 7 163 → 11 | 7 163 → 45 | 0,0% / 0,0% |
| `GET /answer?skill=Java` | 57 → 4 495 | 1,50 → 128,74 | **×85,8** | 2 467,5 → 12,55 | 2 150 → 11 | 6 227 → 26 | 7 121 → 45 | 7 121 → 135 | 0,0% / 0,0% |
| `POST /post (async queue)` | 52 → 4 485 | 1,37 → 128,46 | **×93,8** | 12,94 → 0,84 | 3 → 1 | 5 → 2 | 517 → 6 | 517 → 38 | 0,0% / 0,0% |
| **ИТОГО (TOTAL)** | **249 → 17 987** | **6,57 → 515,18** | **×78,4** | **4 217,3 → 5,29** | **1 725 → 3** | **15 015 → 18** | **15 016 → 31** | **15 018 → 135** | **14,06% / 0,0%** |

> **HTTP-ошибки vs ошибки источника 404:** все **35 ошибок JMeter в `baseline` (14,06% TOTAL, 42,68% на `POST /parse/sync`)** — реальные отказы по таймауту чтения (`SocketTimeoutException: Read timed out` 15 с). В `optimized` зафиксировано **0,0% HTTP-ошибок** на всех `17 987` запросах; ожидаемые ошибки источника 404 для `*99` штатно возвращаются в поле `failures` ответа `200 OK` и учитываются в `vacancy_parsing_errors_total{reason="http_404"}` (133 шт. за серверное окно).

![Сравнение JMeter до и после оптимизации](evidence/chart-jmeter-comparison.png)

### 3.3. Thread Dumps, Heap Dumps и CPU-профиль (VisualVM / Actuator / `jcmd` / JFR)

```bash
# Живые Thread Dumps в пике нагрузки (18-я секунда): через jcmd и Spring Boot Actuator
jcmd <PID> Thread.print > docs/evidence/thread-dump-baseline.txt
curl -s http://127.0.0.1:8080/actuator/threaddump > docs/evidence/actuator-threaddump-baseline.json

# Пост-нагрузочные гистограмма кучи, сводка и верифицированный Heap Dump (.hprof для VisualVM / Eclipse MAT)
jcmd <PID> GC.class_histogram > docs/evidence/heap-histo-baseline.txt
jcmd <PID> GC.heap_info > docs/evidence/heap-info-baseline.txt
jcmd <PID> GC.heap_dump target/exp-run/heap-baseline.hprof
```

Создание корректных бинарных дампов `.hprof` (`JAVA PROFILE 1.0.2`) подтверждено как верификацией заголовка и сегментов HPROF ([`heap-dump-verification-baseline.txt`](evidence/heap-dump-verification-baseline.txt) — **79,70 МБ**; [`heap-dump-verification-optimized.txt`](evidence/heap-dump-verification-optimized.txt) — **97,27 МБ**), так и событиями JFR `jdk.HeapDump = 1` и `jdk.ThreadDump = 1` в [`jfr-summary-baseline.txt`](evidence/jfr-summary-baseline.txt) и [`jfr-summary-optimized.txt`](evidence/jfr-summary-optimized.txt).

#### Анализ Thread Dumps ([`thread-dump-baseline.txt`](evidence/thread-dump-baseline.txt) / [`actuator-threaddump-baseline.json`](evidence/actuator-threaddump-baseline.json) vs [`thread-dump-optimized.txt`](evidence/thread-dump-optimized.txt) / [`actuator-threaddump-optimized.json`](evidence/actuator-threaddump-optimized.json))
- **В `baseline`:** в `jcmd Thread.print` из `89` потоков **`35` потоков находились в `BLOCKED`** (в параллельном `/actuator/threaddump` — `34` из `85`: `32` на `baselineParseLock` и `2` на `baselineCatalogLock`), а в JFR зафиксировано **`287`** событий конкурентного входа в монитор `jdk.JavaMonitorEnter`:
  - **`32` потока** в `jcmd` ждали монитор `baselineParseLock` в `scheduling.VacancyWorker` (`26` HTTP-потоков в `parseAndSaveSync` + `6` фоновых воркеров `vacancy-parse-*` в `processAsyncJob`);
  - **`3` потока** в `jcmd` ждали монитор `baselineCatalogLock` в `catalog.VacancyCatalogRepository` (`2` в `findVacancies` + `1` в `saveVacancy`).
- **В `optimized`:** **`BLOCKED` = 0** и в `jcmd Thread.print` (`89` потоков), и в `/actuator/threaddump` (`85` потоков); число событий `jdk.JavaMonitorEnter` в JFR упало с **`287` до `33`** при ×78 большей нагрузке.

#### Анализ CPU hot methods по JFR ([`jfr-hot-methods-baseline.txt`](evidence/jfr-hot-methods-baseline.txt) vs [`jfr-hot-methods-optimized.txt`](evidence/jfr-hot-methods-optimized.txt))
*(Количество вхождений метода в стеках `jdk.ExecutionSample`)*:
- **В `baseline`** верхние строки стека CPU заняты линейным сканированием таблиц H2: `org.h2.index.IndexCursor.next` (1 992), `org.h2.table.TableFilter.next` (1 974), `Select$LazyResultQueryFlat.fetchNextRow` (1 795), `MVPrimaryIndex$MVStoreCursor.next` (1 254), `Comparison.getValue` (1 013).
- **В `optimized`** профиль CPU при ×78 большей нагрузке сместился на бинарный поиск по B-дереву индексов и кэш страниц: `RowDataType.binarySearch` (1 352), `CacheLongKeyLIRS.get` (578), `FileStore.readPageFromCache` (533), `RowDataType.compareSearchRows` (512), `Page.binarySearch` (508).

![Состояния потоков в Thread Dump и топ-классы в Heap](evidence/chart-threads-heap.png)

---

## 4. Анализ управления памятью и GC (Шаг 3)

Логи G1GC: [`gc-baseline.log`](evidence/gc-baseline.log), [`gc-optimized.log`](evidence/gc-optimized.log); гистограммы кучи: [`heap-histo-baseline.txt`](evidence/heap-histo-baseline.txt), [`heap-histo-optimized.txt`](evidence/heap-histo-optimized.txt); сводки регионов: [`heap-info-baseline.txt`](evidence/heap-info-baseline.txt), [`heap-info-optimized.txt`](evidence/heap-info-optimized.txt).

### Частота сборок мусора и аллокации за серверное окно Prometheus (G1GC, `-Xms256m -Xmx512m`)
События GC отфильтрованы по серверному окну между снимками Prometheus `[before-load, after-load]` (`40,31 с` в `baseline` и `37,49 с` в `optimized`; настроенное окно JMeter — `35 с`, фактическое клиентское окно JTL — `37,90 с` и `34,91 с`), а объём аллокаций получен из дельты счётчика `jvm_gc_memory_allocated_bytes_total` за то же серверное окно. В таблице ниже GC overhead указан для **обоих знаменателей** (серверного окна Prometheus и клиентского окна JTL):

| Метрика GC и памяти | Baseline (Prom `40,31 с` / JTL `37,90 с`, 249 req) | Optimized (Prom `37,49 с` / JTL `34,91 с`, 17 987 req) | Комментарий / изменение |
| --- | ---: | ---: | --- |
| Young GC циклов (частота по окну Prom) | 148 (220,3/мин) | 206 (329,7/мин) | +39% циклов при **×78,4** росте RPS |
| Фаз Concurrent Mark (`Remark` + `Cleanup`) | 0 | 44 | Очистка старого поколения при росте кэша H2 (1,5k → 10,4k строк) |
| Естественных `Full GC` (под нагрузкой и за весь прогон) | **0** | **0** | Ни одной аварийной `Full GC` в обоих режимах |
| Всего STW-пауз в окне (частота по окну Prom) | 148 (220,3/мин) | 250 (400,1/мин) | Young + Concurrent Mark (`Remark`/`Cleanup`) |
| Средняя / p95 / макс. пауза STW (окно) | 2,11 / 2,36 / 2,62 мс | 3,87 / 5,12 / **19,90 мс** | p95 пауз `5,12 мс` при `515 RPS` |
| Суммарное время STW (Overhead по Prom / по JTL) | 312,6 мс (`0,78%` / `0,82%`) | 968,6 мс (`2,58%` / `2,77%`) | Overhead <3% по обоим знаменателям при ×78 нагрузке |
| **Всего аллокаций (`jvm_gc_memory_allocated_bytes_total`)** | 22 185 МБ | 28 936 МБ | ×1,30 суммарно при ×72 числе запросов |
| Скорость аллокаций (по серверному окну Prom) | 550,39 МБ/с | 771,87 МБ/с | ×1,40 темп из-за параллельной работы 30 потоков |
| **Аллокаций на 1 HTTP-запрос JMeter** | **89,10 МБ/запрос** | **1,61 МБ/запрос** | **×55,4 меньше памяти на каждый запрос** |
| Пик Heap до GC / Committed в окне (за весь прогон) | 205 МБ / 256 (258) МБ | 240 МБ / 257 (258) МБ | Признаков утечки на исследованном интервале не обнаружено |

> **О диагностических Full GC в логах:** в [`gc-baseline.log`](evidence/gc-baseline.log) и [`gc-optimized.log`](evidence/gc-optimized.log) строго после окончания окна нагрузки присутствуют по 2 диагностических `Pause Full`: `Heap Inspection Initiated GC` (`45,48` / `36,24 мс` от `GC.class_histogram`) и `Heap Dump Initiated GC` (`32,16` / `28,93 мс` от `GC.heap_dump`). Во время обработки нагрузки естественных Full GC было ровно **0**.

![Динамика Heap и метрики G1GC](evidence/chart-gc-memory.png)

### Какие объекты занимают больше всего памяти (`GC.class_histogram`)
1. **В `baseline`** (`47,84 МБ`, `924 435` экземпляров): `[B` (`byte[]`, `14,17 МБ`), `[C` (`char[]`, **`3,26 МБ`**, 2-е место — лишние `toCharArray()` и строковые копии), `String` (`2,76 МБ`), `Object[]` (`2,61 МБ`), `Value[]` H2 (`1,75 МБ`), `Class` (`1,58 МБ`). Из-за колонки `requirements CLOB` в памяти удерживалось **4 915 живых `org.h2.value.ValueClob`** (`0,19 МБ`) всего после 216 сохранений.
2. **В `optimized`** (`68,68 МБ` после роста БД до `10 409` вакансий и ~62 тыс. навыков, `1 234 483` экземпляров): после замены `CLOB` на `VARCHAR` (неограниченный `CHARACTER VARYING` в H2 без усечения — в памяти хранится как `ValueVarchar`) объекты **`ValueClob` полностью исчезли (`0` шт.)** даже после `13 198` сохранений; объём `[C` (`char[]`) сократился более чем вдвое (**`3,26 → 1,55 МБ`**, с 2-го на 6-е место). Топ кучи составляют рабочие буферы выросшей БД и короткоживущие узлы DOM: `[B` (`30,27 МБ`), `String` (`4,21 МБ`), `Object[]` (`3,91 МБ`), `org.jsoup.nodes.Element` (`1,62 МБ`), `Element$NodeList` (`1,30 МБ`).

---

## 5. Устранение деградации, декларативные `@Transactional` и анализ алгоритмической сложности (Шаг 4)

### 5.1. Выявленные проблемы производительности и их исправление

| # | Проблема | Причина в `baseline` | Исправление в `optimized` | Доказательство эффекта |
| --- | --- | --- | --- | --- |
| 1 | **Повторяющиеся (N+1) SQL-запросы** | `VacancyCatalogRepository.findVacanciesBaseline` выполнял `1 SELECT` по `vacancies` + `N` отдельных `SELECT skill FROM vacancy_skills`; запись навыков делала `N` отдельных `INSERT`. | SQL-фильтрация (`WHERE v.city = ? AND EXISTS (...)`), сортировка и `LIMIT ?` в БД + пакетная догрузка навыков `IN (...)` чанками по 500 (`loadSkillsBatch`) + `jdbc.batchUpdate`. | **`1` SQL-запрос при пустом результате (`N = 0`), ровно `2` при `1 ≤ N ≤ 500` и `1 + ⌈N / 500⌉` при `N > 500`** (вместо `1 + N > 1 500`), проверено JDBC-счётчиком в [`ModeEquivalenceAndConcurrencyTest`](../src/test/java/com/example/vacancyparser/ModeEquivalenceAndConcurrencyTest.java). |
| 2 | **Отсутствие индексов БД** | В [`schema-baseline.sql`](../src/main/resources/schema-baseline.sql) отсутствовали вторичные индексы по `vacancies(city, published_at)` и `vacancy_skills(vacancy_id, skill)`. | В [`schema-optimized.sql`](../src/main/resources/schema-optimized.sql) созданы `idx_vacancies_city_published_at`, `idx_vacancies_published_at`, составной `PRIMARY KEY (vacancy_id, skill)`, `idx_vacancy_skills_vacancy_id`, `idx_vacancy_skills_skill`. | `EXPLAIN ANALYZE` ([`explain-baseline.json`](evidence/explain-baseline.json) → [`explain-optimized.json`](evidence/explain-optimized.json)): `load_answer_by_city_limit50` `tableScan (1501)` → `IDX_VACANCIES_CITY_PUBLISHED_AT (216)`; `load_answer_by_skill_title_limit50` вложенный `EXISTS` `tableScan (8996)` → `PRIMARY_KEY_C (scanCount: 1)`; `load_skills_batch_in` (демонстрационный батч из 3 ID) `tableScan (9001)` → `PRIMARY_KEY_C (scanCount: 19, /* index sorted */)`; `skills_by_vacancy_id` `tableScan (9001)` → `PRIMARY_KEY_C (scanCount: 7)`. |
| 3 | **Частые аллокации и H2 `CLOB`** | `new ObjectMapper()`, `Pattern.compile()`, `new HttpHeaders()`, `String +=`, `toCharArray()`, `List.contains` и колонка `CLOB` (`ValueClob`). | Общий `ObjectMapper`, `static final Pattern`, `SHARED_REQUEST_ENTITY`, `ByteArrayInputStream`, `StringBuilder(256)`, `LinkedHashSet`, замена `CLOB` на неограниченный `VARCHAR` без усечения (полная эквивалентность на 15 999 / 16 000 / 16 001 Unicode-символах проверена тестом). | JMH: `+28–32%` на 1 потоке, `×4,12` (`avgt`) с `parallelStream()`. Аллокации на HTTP-запрос: `89,10 → 1,61 МБ/req` (**×55,4**), `ValueClob`: `4 915 → 0`, `char[]`: `3,26 → 1,55 МБ`. |
| 4 | **Грубая синхронизация потоков** | `synchronized` на `baselineCatalogLock`, `baselineQueueLock` и `baselineParseLock` сериализовал все HTTP-потоки и воркеры. | Удалена грубая синхронизация; идемпотентность через `UNIQUE(active_vacancy_id)` с перехватом `DuplicateKeyException`, `ConcurrentHashMap` в `ParsingMetrics`, пул HikariCP. | `BLOCKED` в Thread Dump: **`35 → 0`** (в `/actuator/threaddump` `34 → 0`, пик Grafana `66 → 0`, `jdk.JavaMonitorEnter`: `287 → 33`); `p95` `POST /parse/sync`: **`15 016 → 12 мс`** (**×1 251**), таймауты `42,68% → 0,0%`. |

### 5.2. Декларативное управление транзакциями (`@Transactional`)
В рамках рефакторинга исходного учебного проекта вся работа с H2 (в обоих режимах — `baseline` и `optimized`) переведена с программного `TransactionTemplate` на **декларативные транзакции Spring (`@Transactional`)** без self-invocation:
- **Чтение (`@Transactional(readOnly = true)`):** `VacancyCatalogRepository.findVacancies`, `countVacancies`, `explainPlans` и `ParseJobRepository.loadActiveJobsByVacancyId`, `findActiveByVacancyId`, `queuedJobs`, `findById` — подсказывают JDBC-драйверу/пулу режим только для чтения.
- **Запись (`@Transactional`):** `VacancyCatalogRepository.saveVacancy`, `seedCatalog` (вызывается из отдельного бина [`CatalogSeeder`](../src/main/java/com/example/vacancyparser/catalog/CatalogSeeder.java) через прокси Spring, а не из `@PostConstruct`), `ParseJobRepository.insertQueuedBatch`, `insertQueuedSingle`, `markRunning`, `markSucceeded`, `fail`.
- **Межконтекстная атомарная транзакция:** [`ParseJobService.completeJob(UUID jobId, Vacancy vacancy)`](../src/main/java/com/example/vacancyparser/scheduling/ParseJobService.java) помечен `@Transactional` и объединяет `catalogRepository.saveVacancy(vacancy)` и `jobRepository.markSucceeded(jobId)` в одну транзакцию `REQUIRED`. Наличие AOP-прокси и реальный откат обеих таблиц при ошибке доказаны интеграционным тестом `declarativeTransactionalRollsBackVacancyWhenJobCompletionFails` в [`VacancyRepositoryTest.java`](../src/test/java/com/example/vacancyparser/VacancyRepositoryTest.java).
- **Изоляция конкурентных конфликтов:** при параллельной постановке одинаковых ссылок `ParseJobService.enqueueOptimized` вызывает `@Transactional` `jobRepository.insertQueuedBatch`; при `DuplicateKeyException` транзакция пакета чисто откатывается на выходе из прокси, и сервис повторяет постановку через отдельный `@Transactional` `jobRepository.insertQueuedSingle` (проверено 16-поточным тестом `handlesConcurrentEnqueueOfSameLinkWithoutErrors`).

### 5.3. Анализ алгоритмической сложности критических участков кода (Big-O)

Сложность SQL-запросов ниже оценена раздельно по реальным планам выполнения из [`explain-baseline.json`](evidence/explain-baseline.json) и [`explain-optimized.json`](evidence/explain-optimized.json) (включая точные SQL-запросы нагрузочного сценария JMeter с `ORDER BY` и `LIMIT 50`):

| Критический участок | Класс и метод | `Baseline` / альтернатива | Реализация в `optimized` (Big-O) | Обоснование выбора алгоритма / структуры данных |
| --- | --- | --- | --- | --- |
| **1a. Поиск по городу + `ORDER BY published_at DESC, id LIMIT K`** | [`VacancyCatalogRepository.findVacancies`](../src/main/java/com/example/vacancyparser/catalog/VacancyCatalogRepository.java) (`load_answer_by_city_limit50`) | **`O(V + M_city·S + M_city log M_city)`** | **`O(log V + M_city + M_city log K + K log S + K·d)`** | В `baseline` полный `tableScan` по `vacancies` (`1 501`) + для каждой строки из `M_city` полный `tableScan` по `vacancy_skills` (`9 001`). В `optimized` B-tree индекс `IDX_VACANCIES_CITY_PUBLISHED_AT` сокращает выборку до `M_city = 215` московских вакансий (`scanCount: 216` с учётом завершающего шага курсора), H2 отбирает `K = min(limit, M_city)` строк, а `loadSkillsBatch` догружает навыки за 1 запрос `IN (...)` по `PRIMARY_KEY_C` (`/* index sorted */`: в демонстрационном плане `load_skills_batch_in` для 3 ID `scanCount: 19`; при `K = 50` и 6 навыках — `K·d + 1 = 301` вместо полного `tableScan 9 001`) и раскладывает их в `HashMap<>(rows.size() * 2)` за амортизированное `O(1)`. При `K = 0` выполняется ровно 1 SQL-запрос (`O(log V)`). |
| **1b. Фильтрация по навыку (`EXISTS`) + `ORDER BY LOWER(title) LIMIT K`** | [`VacancyCatalogRepository.findVacancies`](../src/main/java/com/example/vacancyparser/catalog/VacancyCatalogRepository.java) (`load_answer_by_skill_title_limit50`) | **`O(V + V·S + M_skill log M_skill)`** | **`O(V log S + M_skill log M_skill + K log S + K·d)`** *(с top-K: `M_skill log K`)* | Функциональных индексов по `LOWER(title)` / `LOWER(city)` нет, поэтому в плане `load_answer_by_skill_title_limit50` внешний проход по `VACANCIES` остаётся линейным (`tableScan`, `scanCount: 1501`), а `M_skill` совпавших строк сортируются по `LOWER(title)`. Главный выигрыш достигнут за счёт устранения вложенного `tableScan`: проверка `EXISTS` по `vacancy_skills` выполняется по составному `PRIMARY_KEY_C` за `O(log S)` (`scanCount: 1` вместо `8 996` в `baseline`), а навыки загружаются только для итоговых `K = 50` строк (`IN (...)`), а не для всех `V` записей. |
| **2. Дедупликация навыков из HTML** | [`HabrVacancyParser.extractSkills*`](../src/main/java/com/example/vacancyparser/ingestion/HabrVacancyParser.java) | **`O(d²)`** (`List.contains`) | **`O(d)`** (`LinkedHashSet`) | В `baseline` проверка уникальности делалась линейным поиском `if (!skills.contains(cleaned))` по `ArrayList` (`O(d)` на каждый из `d` чипов → `O(d²)`) + `Pattern.compile` в цикле. В `optimized` использован `LinkedHashSet<String>` — проверка и вставка за амортизированное `O(1)` с сохранением исходного порядка навыков. |
| **3. Сборка строки требований** | [`HabrVacancyParser.buildRequirements*`](../src/main/java/com/example/vacancyparser/ingestion/HabrVacancyParser.java) | **`O(M² · L)`** (`String +=`) | **`O(M · L)`** (`StringBuilder`) | В `baseline` конкатенация `details = details + ...` в цикле по `M` пунктам длины `L` на каждой итерации копировала всю накопленную строку (`O(M²·L)` аллокаций). В `optimized` предразмеренный `StringBuilder(256)` дописывает за амортизированное `O(1)` на символ (`O(M·L)`), а регулярные выражения вынесены в `static final Pattern` (`O(1)` переиспользование). |
| **4. Обоснование структуры данных для реестра метрик** *(единая реализация в обоих режимах)* | [`ParsingMetrics`](../src/main/java/com/example/vacancyparser/observability/ParsingMetrics.java) | Альтернатива: `Collections.synchronizedMap` — **`O(T)`** контенция на общем мониторе | Выбрано: **`ConcurrentHashMap`** — **`O(1)` быстрый путь чтения** без коллизий + **`AtomicLong` CAS** | `ParsingMetrics` используется в обоих режимах одинаково. Выбор `ConcurrentHashMap` вместо `synchronizedMap` обоснован профилем доступа: множество ключей этапов (`4`) и причин ошибок фиксировано и мало. При первом обращении (или при коллизии в бакете) `computeIfAbsent` синхронизирует только конкретный бакет, а на типичном быстром пути для уже зарегистрированных неконфликтующих ключей (>52 тыс. вызовов за 35 с из 30+ потоков; 4 ключа этапов попадают в разные бакеты) чтение `Timer`/`Counter` выполняется за `O(1)` без блокировок и без аллокаций билдеров. |
| **5. Очередь задач и пакетный парсинг** | [`VacancyWorker`](../src/main/java/com/example/vacancyparser/scheduling/VacancyWorker.java), [`ParsingBenchmark`](../src/main/java/com/example/vacancyparser/benchmark/ParsingBenchmark.java) | **`O(T)`** сериализация / **`O(B · H)`** | **`O(1)`** очередь / **`O(B · H / P)`** | В `VacancyWorker` используется ограниченная `ArrayBlockingQueue(64)` на кольцевом массиве (`offer`/`poll` за `O(1)` без аллокации узлов, в отличие от `LinkedBlockingQueue`) + дедупликация по B-tree `UNIQUE`-индексу `O(log J)`. В JMH для пачки из `B=50` HTML-документов переход от однопоточного цикла `O(B·H)` к `parallelStream()` (`ForkJoinPool` на `P` ядрах) снизил среднее время до `O(B·H/P)` (`8,53 → 2,74 мс`). |

**Пример из кода ([`ParsingMetrics.java`](../src/main/java/com/example/vacancyparser/observability/ParsingMetrics.java) — кэширование `Timer` в `ConcurrentHashMap`):**
```java
private final ConcurrentHashMap<String, Timer> stageTimers = new ConcurrentHashMap<>();

public void recordStageDuration(String stage, long durationNanos) {
    stageTimers.computeIfAbsent(stage, key -> Timer.builder("vacancy.parsing.stage.duration")
                    .tag("stage", key).tag("mode", mode)
                    .publishPercentileHistogram().register(registry))
            .record(durationNanos, TimeUnit.NANOSECONDS);
}
```
После однократной ленивой регистрации ключа (`fetch_html`, `dom_parse`, `extract_fields`, `db_save`, распределённых по разным бакетам) повторные вызовы `computeIfAbsent` на типичном быстром пути (без хеш-коллизий в бакете) читают готовый `Timer` за `O(1)` без захвата мониторов и не создают временных объектов на горячем пути парсинга.

---

## 6. Настройка OpenTelemetry и Jaeger для трейсинга (Шаг 5)

В [`pom.xml`](../pom.xml) подключены `micrometer-tracing-bridge-otel` и `opentelemetry-exporter-otlp`, в [`application.properties`](../src/main/resources/application.properties) включено 100% сэмплирование и OTLP-экспорт на `http://127.0.0.1:4318/v1/traces`, а паттерн логов выводит `%X{traceId}` и `%X{spanId}`.

**Механизмы сквозного распространения контекста (проверены интеграционным тестом [`TracingPropagationTest.java`](../src/test/java/com/example/vacancyparser/TracingPropagationTest.java)):**
1. **HTTP-клиент → HTTP-сервер (W3C `traceparent`):** в [`VacancyParserApplication.java`](../src/main/java/com/example/vacancyparser/VacancyParserApplication.java) `RestTemplate` создаётся через `RestTemplateBuilder`, что включает автоинструментацию Micrometer Observation / OpenTelemetry. При вызове источника внутри `vacancy.parse.fetch-html` создаётся клиентский спан `http get` (`SPAN_KIND_CLIENT`), заголовок `traceparent` передаётся по HTTP, и обработчик `/mock/vacancies/{id}` продолжает ту же трассу серверным спаном `http get /mock/vacancies/{id}` (`SPAN_KIND_SERVER`).
2. **Асинхронная очередь `POST /post` → `parse_jobs` → `VacancyWorker`:** [`ParseJobService`](../src/main/java/com/example/vacancyparser/scheduling/ParseJobService.java) инжектирует текущий W3C `traceparent` в колонку `parse_jobs.traceparent` (поле помечено `@JsonIgnore` и не попадает в публичный JSON), а [`VacancyWorker`](../src/main/java/com/example/vacancyparser/scheduling/VacancyWorker.java) при обработке задачи в пуле `ThreadPoolExecutor(8)` извлекает родительский контекст через `Propagator.extract(...)` и запускает спан `vacancy.parse` (`SPAN_KIND_CONSUMER`, `parse.trigger=async`, `messaging.system=h2-parse-jobs`) как продолжение исходной трассы `POST /post`.
3. **Границы реализованного трейсинга:** JDBC-запросы к H2 трассируются на уровне прикладного спана `vacancy.parse.db-save` (отдельный драйверный JDBC-перехватчик не подключался). Для асинхронной связки 1-к-N (`POST /post` → 1–20 задач) использована модель `parent-child` через `parse_jobs.traceparent`, обеспечивающая единый waterfall в Jaeger; при будущем переходе на Kafka с батчевым чтением от разных продюсеров предпочтительнее использовать OpenTelemetry `Span Link`.

Пример структурированных логов этапов парсинга из [`parse-stage-timings-optimized.log`](evidence/parse-stage-timings-optimized.log) (контрольный ответ [`sample-sync-optimized.json`](evidence/sample-sync-optimized.json)):

```text
# Асинхронный POST /post (два параллельных воркера vacancy-parse-1 и vacancy-parse-2 с единым traceId от POST /post)
2026-12-28T22:59:43.082+05:00  INFO [vacancy-parser,0f7407df9880df9dc3d41dda5f63b35c,906c4339dc9c69dd] ... [vacancy-parse-1] ...
c.e.v.ingestion.HabrVacancyParser : Parse timings [mode=optimized] vacancyId=900003 htmlBytes=11182 fetchMs=6.26 domMs=0.93 extractMs=1.46 dbSaveMs=2.22 totalMs=11.25
2026-12-28T22:59:43.082+05:00  INFO [vacancy-parser,0f7407df9880df9dc3d41dda5f63b35c,3e6a528fcf90eefc] ... [vacancy-parse-2] ...
c.e.v.ingestion.HabrVacancyParser : Parse timings [mode=optimized] vacancyId=900004 htmlBytes=11166 fetchMs=6.08 domMs=1.11 extractMs=1.38 dbSaveMs=2.26 totalMs=11.26

# Синхронный POST /parse/sync (900001, 900002 + ошибочный 900099 -> HTTP 404)
2026-12-28T22:59:43.111+05:00  INFO [vacancy-parser,84f88f7fd8d2b37ea099a3d4f974cfe8,e3f58972e7246b3c] ... [0.1-8080-exec-9] ...
c.e.v.ingestion.HabrVacancyParser : Parse timings [mode=optimized] vacancyId=900001 htmlBytes=11176 fetchMs=3.82 domMs=0.93 extractMs=1.13 dbSaveMs=0.97 totalMs=7.14
2026-12-28T22:59:43.117+05:00  INFO [vacancy-parser,84f88f7fd8d2b37ea099a3d4f974cfe8,33b4d85be46a43c0] ... [0.1-8080-exec-9] ...
c.e.v.ingestion.HabrVacancyParser : Parse timings [mode=optimized] vacancyId=900002 htmlBytes=11127 fetchMs=2.79 domMs=1.15 extractMs=0.99 dbSaveMs=0.58 totalMs=5.80
```

### Диаграммы выполнения запросов в Jaeger
Скриншоты реального Jaeger UI (`http://127.0.0.1:16686`, выгрузка 21 трассы сохранена в [`jaeger-traces.json`](evidence/jaeger-traces.json)):

![Jaeger UI: список трасс сервиса vacancy-parser](evidence/jaeger-traces-list.png)

1. **Синхронная распределённая трасса `POST /parse/sync`** (`traceId = 84f88f7fd8d2b37ea099a3d4f974cfe8`, длительность **28,53 мс**, **19 спанов**, глубина 5):
   - `http post /parse/sync` (`SERVER`, `28,53 мс`)
     - `vacancy.parse` (`vacancy.id=900001`, `parse.trigger=sync`, `7,49 мс`)
       - `vacancy.parse.fetch-html` (`3,81 мс`, лог `fetchMs=3.82`) → `http get` (`CLIENT`, `3,68 мс`) → `http get /mock/vacancies/{id}` (`SERVER`, `1,54 мс`)
       - `vacancy.parse.dom-parse` (`0,91 мс`, лог `domMs=0.93`), `vacancy.parse.extract-fields` (`1,12 мс`, лог `extractMs=1.13`), `vacancy.parse.db-save` (`1,01 мс`, лог `dbSaveMs=0.97`)
     - `vacancy.parse` (`vacancy.id=900002`, `6,09 мс`) → `fetch-html` (`2,78 мс`) → `http get` (`CLIENT`, `2,65 мс`) → `/mock/vacancies/{id}` (`SERVER`, `0,90 мс`) + `dom-parse` (`1,12 мс`), `extract-fields` (`0,97 мс`), `db-save` (`0,61 мс`)
     - `vacancy.parse` (`vacancy.id=900099`, `error.reason=http_404`, статус `ERROR`, `12,48 мс`) → `fetch-html` (`ERROR`, `11,64 мс`) → `http get` (`CLIENT`, `ERROR`, `11,10 мс`) → `/mock/vacancies/{id}` (`SERVER`, `3,81 мс`, HTTP 404).

![Jaeger UI: синхронная трасса POST /parse/sync с HTTP CLIENT → SERVER](evidence/jaeger-trace-waterfall.png)

2. **Сквозная асинхронная трасса `POST /post`** (`traceId = 0f7407df9880df9dc3d41dda5f63b35c`, длительность **518,79 мс**, **15 спанов**, глубина 5):
   - `http post /post` (`SERVER`, `+0,00 мс`, `13,46 мс`, сохранение `traceparent` в `parse_jobs`)
   - через `507 мс` ожидания цикла `@Scheduled` оба воркера (`vacancy-parse-1` и `vacancy-parse-2`) параллельно продолжают ту же трассу дочерними спанами `vacancy.parse` (`CONSUMER`, `parse.trigger=async`, `900003` — `11,63 мс` и `900004` — `11,67 мс`), каждый с цепочкой `fetch-html → http get (CLIENT) → /mock/vacancies/{id} (SERVER) → dom-parse → extract-fields → db-save`.

![Jaeger UI: сквозная асинхронная трасса POST /post → parse_jobs → VacancyWorker → /mock](evidence/jaeger-async-waterfall.png)

![Детализация времени этапов парсинга по данным Jaeger](evidence/chart-jaeger-stages.png)

---

## 7. Итоговые выводы

1. **Пропускная способность и задержки (JMeter, 30 пользователей, настройка `35 с`, фактическое окно JTL `37,90 / 34,91 с`):** совокупный RPS вырос в **78,4 раза** (`6,57 → 515,18 req/s`), средняя задержка снизилась в **797 раз** (`4 217,3 → 5,29 мс`), `p95` — в **834 раза** (`15 015 → 18 мс`), доля HTTP-таймаутов упала с **14,06% (42,68% на `/parse/sync`) до 0,0%**. По данным `/actuator/metrics/http.server.requests` среднее время обработки всех HTTP-запросов сократилось в **889 раз** (`2 544,3 → 2,86 мс`).
2. **Потоки и CPU:** устранение грубых `synchronized`-блокировок убрало все `BLOCKED`-потоки в `jcmd Thread.print` (`35 → 0`), `/actuator/threaddump` (`34 → 0` на двух мониторах) и Grafana (`66 → 0`), снизило число `jdk.JavaMonitorEnter` в JFR (`287 → 33`) и разблокировало утилизацию CPU с ~10% до 38%.
3. **База данных и `@Transactional`:** составные индексы H2, пакетная выборка навыков (`1` запрос при `N = 0`, ровно `2` при `1 ≤ N ≤ 500`, `1 + ⌈N / 500⌉` при `N > 500`) и декларативные `@Transactional` / `@Transactional(readOnly = true)` перевели реальные нагрузочные планы `EXPLAIN ANALYZE` с `tableScan (9 001 / 8 996)` на индексный поиск `PRIMARY_KEY_C` (`scanCount: 19` с `/* index sorted */` для демонстрационного `IN`-батча из 3 ID и `scanCount: 1` для `EXISTS`) и `IDX_VACANCIES_CITY_PUBLISHED_AT` (`scanCount: 216` — 215 строк Москвы + завершение курсора вместо `1 501`) при подтверждённом тестом атомарном откате.
4. **Память, GC и сложность алгоритмов:** переход от `O(V·S)` / `O(d²)` / `O(M²·L)` к индексированному поиску + пакетному `IN` / `LinkedHashSet O(d)` / `StringBuilder O(M·L)` / `ConcurrentHashMap O(1)` (быстрый путь чтения) и замена `CLOB` на неограниченный `VARCHAR` (без усечения) сократили аллокации на один HTTP-запрос в **55,4 раза** (`89,10 → 1,61 МБ/req`), убрали `ValueClob` (`4 915 → 0`) и обеспечили **0 естественных Full GC** под нагрузкой (GC overhead `< 2,8%` по обоим окнам; признаков утечки на исследованном интервале не обнаружено).
5. **Микробенчмарки (JMH):** однопоточные оптимизации дали **+28–32%**, а `parallelStream()` на батче из 50 HTML — ускорение **×4,12** по среднему времени (`11,295 → 2,744 мс`, **×3,77** по пропускной способности).
6. **Архитектура и наблюдаемость:** сервис структурирован как модульный монолит из 4 ацикличных Bounded Contexts (`ingestion`, `scheduling`, `catalog`, `observability`) с логическим разделением таблиц, планом эволюции к *Database-per-Service* и полным стеком наблюдаемости (**Spring Boot Actuator + Micrometer + Prometheus + Grafana + GC/JFR/HPROF + сквозной W3C-трейсинг OpenTelemetry → Jaeger** для синхронных и асинхронных запросов).
