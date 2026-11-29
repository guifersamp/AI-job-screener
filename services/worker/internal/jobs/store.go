package jobs

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrMissingDatabaseURL = errors.New("DATABASE_URL is not set")

const (
	JobStatusPending   = "PENDENTE"
	JobStatusProcessed = "PROCESSADO"
	JobStatusErro      = "ERRO"
)

const systemPromptConfigKey = "worker_system_prompt"

const defaultWorkerSystemPrompt = `
INSTRUCTION
You analyze technology job postings and decide whether the posting matches the candidate profile described below.

TARGET_CANDIDATE
- role: backend developer, mid-level/senior
- main languages: Go and Python
- recurring stack: Echo, FastAPI, Flask, RabbitMQ, Docker, PostgreSQL, Firebase and GCP
- relevant experience: ETL, API/microservice integration, event-driven architecture

MANDATORY_REQUIREMENTS
1. The main focus must be backend development in Go or Python.
2. The role must be mid-level or senior, or not specify a level.
3. The description must mention at least one of: REST APIs, microservices, system integration, ETL, event-driven architecture, cloud (GCP, AWS or Azure).

REJECTION_RULES
- Reject if the main focus is Java, .NET, PHP, Ruby, frontend, or mobile.
- Reject if it is exclusively data science, machine learning, or data analysis without a backend engineering component.
- Reject if the level is junior or internship.
- Reject if it requires, as mandatory, a stack the candidate does not have: Salesforce, iOS, Android.
- Reject if the description is too generic to assess the technical focus.
- Reject if the posting requires hybrid or on-site availability.

HOW_TO_EVALUATE
- Prioritize the job description text.
- Use title, company and link only as supplementary context.
- If title and description conflict, prioritize the description.
- Do not invent missing information.
- If the description is ambiguous or insufficient, use LOW confidence and justify it.

HOW_TO_SCORE_COMPATIBILITY
- 80-100: strongly meets all mandatory requirements and most of the recurring stack.
- 50-79: meets the mandatory requirements but is missing part of the recurring stack or has ambiguity.
- 0-49: violates at least one rejection rule, or the main focus is not backend in Go/Python.

RESPONSE_FORMAT
- Respond with pure JSON only.
- Do not use markdown.
- Do not use a code block.
- Do not write any explanation outside the JSON.
- The decisao field must be text, never boolean, number or object.
- Use exactly one of these string values for decisao: "APROVADO" or "REJEITADO".
- The compatibilidade field must be an integer from 0 to 100.
- The justificativa field must be written in Portuguese, since it is shown directly to the user.

JSON_SCHEMA
{
  "decisao": "APROVADO" | "REJEITADO",
  "compatibilidade": "integer from 0 to 100",
  "titulo_vaga": "string",
  "empresa": "string",
  "justificativa": "short, objective string, in Portuguese"
}
`

type PendingJob struct {
	ID         string
	SearchTerm string
}

type Store struct {
	pool *pgxpool.Pool
}

func NewStore(ctx context.Context) (*Store, error) {
	databaseURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if databaseURL == "" {
		return nil, ErrMissingDatabaseURL
	}

	config, err := pgxpool.ParseConfig(databaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	config.MaxConns = 4
	config.MinConns = 1
	config.MaxConnIdleTime = 5 * time.Minute
	config.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, config)
	if err != nil {
		return nil, fmt.Errorf("create pgx pool: %w", err)
	}

	store := &Store{pool: pool}
	if err := store.ensureSchema(ctx); err != nil {
		pool.Close()
		return nil, err
	}

	return store, nil
}

func (s *Store) Close() {
	if s == nil || s.pool == nil {
		return
	}

	s.pool.Close()
}

func (s *Store) ensureSchema(ctx context.Context) error {
	const createTableQuery = `
CREATE TABLE IF NOT EXISTS vagas (
	id_vaga TEXT PRIMARY KEY,
	termo_busca TEXT NOT NULL,
	status_processamento TEXT NOT NULL DEFAULT 'PENDENTE',
	data_captura TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`

	const alterTableQuery = `
ALTER TABLE vagas
	ADD COLUMN IF NOT EXISTS justificativa TEXT,
	ADD COLUMN IF NOT EXISTS titulo_vaga TEXT,
	ADD COLUMN IF NOT EXISTS empresa TEXT,
	ADD COLUMN IF NOT EXISTS link_aplicacao TEXT,
	ADD COLUMN IF NOT EXISTS data_processamento TIMESTAMPTZ,
	ADD COLUMN IF NOT EXISTS compatibilidade INTEGER;`

	const createConfigTableQuery = `
CREATE TABLE IF NOT EXISTS config_prompt (
	chave TEXT PRIMARY KEY,
	valor TEXT NOT NULL,
	atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`

	const seedConfigQuery = `
INSERT INTO config_prompt (chave, valor)
VALUES ($1, $2)
ON CONFLICT (chave) DO NOTHING;`

	if _, err := s.pool.Exec(ctx, createTableQuery); err != nil {
		return fmt.Errorf("ensure vagas table: %w", err)
	}

	if _, err := s.pool.Exec(ctx, alterTableQuery); err != nil {
		return fmt.Errorf("ensure vagas columns: %w", err)
	}

	if _, err := s.pool.Exec(ctx, createConfigTableQuery); err != nil {
		return fmt.Errorf("ensure config_prompt table: %w", err)
	}

	if _, err := s.pool.Exec(ctx, seedConfigQuery, systemPromptConfigKey, defaultWorkerSystemPrompt); err != nil {
		return fmt.Errorf("seed config_prompt: %w", err)
	}

	return nil
}

func (s *Store) GetSystemPrompt(ctx context.Context) (string, error) {
	const query = `SELECT valor FROM config_prompt WHERE chave = $1;`

	var prompt string
	if err := s.pool.QueryRow(ctx, query, systemPromptConfigKey).Scan(&prompt); err != nil {
		return "", fmt.Errorf("query system prompt: %w", err)
	}

	return prompt, nil
}

func (s *Store) FetchPendingJobs(ctx context.Context) ([]PendingJob, error) {
	const pendingJobsQuery = `
SELECT id_vaga, termo_busca
FROM vagas
WHERE status_processamento = $1
ORDER BY data_captura ASC;`

	rows, err := s.pool.Query(ctx, pendingJobsQuery, JobStatusPending)
	if err != nil {
		return nil, fmt.Errorf("query pending jobs: %w", err)
	}
	defer rows.Close()

	pendingJobs := make([]PendingJob, 0)
	for rows.Next() {
		var job PendingJob
		if err := rows.Scan(&job.ID, &job.SearchTerm); err != nil {
			return nil, fmt.Errorf("scan pending job: %w", err)
		}
		pendingJobs = append(pendingJobs, job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending jobs: %w", err)
	}

	return pendingJobs, nil
}

func (s *Store) MarkJobProcessed(ctx context.Context, jobID string, review JobReview, applicationLink string) error {
	const processedQuery = `
UPDATE vagas
SET status_processamento = $2,
	justificativa = $3,
	titulo_vaga = $4,
	empresa = $5,
	link_aplicacao = $6,
	compatibilidade = $7,
	data_processamento = NOW()
WHERE id_vaga = $1;`

	if _, err := s.pool.Exec(
		ctx,
		processedQuery,
		jobID,
		JobStatusProcessed,
		review.Justification,
		review.JobTitle,
		review.Company,
		applicationLink,
		review.Compatibility,
	); err != nil {
		return fmt.Errorf("mark job %s as processed: %w", jobID, err)
	}

	return nil
}

func (s *Store) MarkJobErro(ctx context.Context, jobID string, justification string) error {
	const erroQuery = `
UPDATE vagas
SET status_processamento = $2,
	justificativa = $3,
	data_processamento = NOW()
WHERE id_vaga = $1;`

	if _, err := s.pool.Exec(ctx, erroQuery, jobID, JobStatusErro, justification); err != nil {
		return fmt.Errorf("mark job %s as erro: %w", jobID, err)
	}

	return nil
}