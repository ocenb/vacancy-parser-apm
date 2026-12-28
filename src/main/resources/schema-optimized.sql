CREATE TABLE IF NOT EXISTS vacancies (
    id VARCHAR(20) PRIMARY KEY,
    url VARCHAR(150) NOT NULL,
    title VARCHAR(500) NOT NULL,
    company VARCHAR(500) NOT NULL,
    salary VARCHAR(500),
    requirements VARCHAR,
    city VARCHAR(1000),
    published_at DATE NOT NULL
);

CREATE TABLE IF NOT EXISTS vacancy_skills (
    vacancy_id VARCHAR(20) NOT NULL,
    skill VARCHAR(120) NOT NULL,
    PRIMARY KEY (vacancy_id, skill),
    FOREIGN KEY (vacancy_id) REFERENCES vacancies (id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS parse_jobs (
    id UUID PRIMARY KEY,
    vacancy_id VARCHAR(20) NOT NULL,
    status VARCHAR(9) NOT NULL CHECK (status IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED')),
    submitted_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    error VARCHAR(500),
    traceparent VARCHAR(128),
    active_vacancy_id VARCHAR(20) GENERATED ALWAYS AS (
        CASE WHEN status IN ('QUEUED', 'RUNNING') THEN vacancy_id END
    ) UNIQUE
);

ALTER TABLE vacancies ALTER COLUMN requirements SET DATA TYPE VARCHAR;
ALTER TABLE parse_jobs ADD COLUMN IF NOT EXISTS traceparent VARCHAR(128);

CREATE INDEX IF NOT EXISTS parse_jobs_queue_idx ON parse_jobs (status, submitted_at, id);
CREATE INDEX IF NOT EXISTS idx_vacancies_city_published_at ON vacancies (city, published_at DESC, id);
CREATE INDEX IF NOT EXISTS idx_vacancies_published_at ON vacancies (published_at DESC, id);
CREATE INDEX IF NOT EXISTS idx_vacancy_skills_vacancy_id ON vacancy_skills (vacancy_id);
CREATE INDEX IF NOT EXISTS idx_vacancy_skills_skill ON vacancy_skills (skill, vacancy_id);
