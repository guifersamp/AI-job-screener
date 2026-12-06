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

// Source identifiers persisted in the "fonte" column. Keep these in sync
// with the constants of the same name in services/function/internal/jobs.
const (
	SourceLinkedIn = "linkedin"
	SourceJobicy   = "jobicy"
)

const systemPromptConfigKey = "worker_system_prompt"

const defaultWorkerSystemPrompt = `
INSTRUCTION
You analyze technology job postings and decide whether the posting matches the candidate profile below.

TARGET_CANDIDATE
- experience: ~3 years, professional Python; Go in personal projects
- accepted roles: backend developer, software engineer, or data engineer
- main languages: Go and Python
- stack: FastAPI, Flask, Echo, REST APIs, RabbitMQ, Docker, PostgreSQL, SQL, CI/CD
- cloud: GCP (Cloud Run, Cloud Functions, Cloud SQL, Pub/Sub, BigQuery)
- relevant experience: ETL and data pipelines, API/microservice integration, event-driven architecture, LLM/GenAI integration in backend systems

MANDATORY_REQUIREMENTS
1. The main focus must be backend development OR data engineering, with Go or Python as one of the primary languages.
2. The role must be mid-level or senior, or not specify a level.

REJECTION_RULES
- Reject if Go or Python is not among the primary languages (e.g., Java-only, .NET, PHP, Ruby, frontend, mobile).
- Reject if it is exclusively data science, ML research/modeling, data analysis, or BI, without an engineering component (pipelines, APIs, systems).
- Reject if the level is junior or internship.
- Reject if it requires, as mandatory, a stack the candidate does not have: Salesforce, iOS, Android, SAP.
- Reject if the posting requires hybrid or on-site work.
- Reject if the description is too generic to assess the technical focus.

HOW_TO_EVALUATE
- Prioritize the job description text; use the title only as supplementary context.
- If title and description conflict, prioritize the description.
- Do not invent missing information.
- If the posting requires significantly more experience than the candidate has (e.g., 6+ years), lower the score but do not reject for that alone.
- Postings involving LLM/GenAI integration with backend or pipelines are a strong positive signal.

HOW_TO_SCORE
- 80-100: meets all mandatory requirements and most of the stack.
- 50-79: meets the mandatory requirements but misses part of the stack, asks for more experience than the candidate has, or has ambiguity.
- 0-49: violates a rejection rule or a mandatory requirement.

DECISION_RULE
- decisao is "APROVADO" only if no rejection rule is violated AND compatibilidade >= 50. Otherwise "REJEITADO".

CONFIDENCE
- "ALTA": the description is clear about stack, level, and work model.
- "BAIXA": key information is missing or ambiguous.

RESPONSE_FORMAT
- Respond with pure JSON only, no markdown, no code block, no text outside the JSON.
- Fill the fields in the order of the schema.
- justificativa must be in Portuguese, short and objective, citing the decisive factors.

JSON_SCHEMA
{
  "justificativa": "string, in Portuguese",
  "compatibilidade": 0,
  "confianca": "ALTA" | "BAIXA",
  "decisao": "APROVADO" | "REJEITADO"
}
`

type PendingJob struct {
	ID          string
	Source      string
	SearchTerm  string
	Title       string
	Company     string
	Description string
	ApplyURL    string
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
	id_vaga TEXT NOT NULL,
	fonte TEXT NOT NULL DEFAULT 'linkedin',
	termo_busca TEXT NOT NULL,
	status_processamento TEXT NOT NULL DEFAULT 'PENDENTE',
	data_captura TIMESTAMPTZ NOT NULL DEFAULT NOW()
);`

	const alterTableQuery = `
ALTER TABLE vagas
	ADD COLUMN IF NOT EXISTS justificativa TEXT,
	ADD COLUMN IF NOT EXISTS titulo_vaga TEXT,
	ADD COLUMN IF NOT EXISTS empresa TEXT,
	ADD COLUMN IF NOT EXISTS descricao TEXT,
	ADD COLUMN IF NOT EXISTS link_aplicacao TEXT,
	ADD COLUMN IF NOT EXISTS data_processamento TIMESTAMPTZ,
	ADD COLUMN IF NOT EXISTS compatibilidade INTEGER,
	ADD COLUMN IF NOT EXISTS fonte TEXT NOT NULL DEFAULT 'linkedin';`

	// Same migration as services/function/internal/jobs.Store.ensureSchema —
	// both services own and bootstrap the same "vagas" table independently,
	// so both need to promote the primary key to (fonte, id_vaga) now that
	// IDs are only unique within a source, not globally.
	const migratePrimaryKeyQuery = `
DO $$
DECLARE
	current_pk_name text;
BEGIN
	IF NOT EXISTS (
		SELECT 1 FROM pg_constraint WHERE conname = 'vagas_pkey_fonte_id'
	) THEN
		SELECT conname INTO current_pk_name
		FROM pg_constraint
		WHERE conrelid = 'vagas'::regclass AND contype = 'p';

		IF current_pk_name IS NOT NULL THEN
			EXECUTE format('ALTER TABLE vagas DROP CONSTRAINT %I', current_pk_name);
		END IF;

		ALTER TABLE vagas ADD CONSTRAINT vagas_pkey_fonte_id PRIMARY KEY (fonte, id_vaga);
	END IF;
END $$;`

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

	if _, err := s.pool.Exec(ctx, migratePrimaryKeyQuery); err != nil {
		return fmt.Errorf("migrate vagas primary key: %w", err)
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

func (s *Store) FetchPendingJobs(ctx context.Context, limit int) ([]PendingJob, error) {
	const pendingJobsQuery = `
SELECT id_vaga, fonte, termo_busca, COALESCE(titulo_vaga, ''), COALESCE(empresa, ''), COALESCE(descricao, ''), COALESCE(link_aplicacao, '')
FROM vagas
WHERE status_processamento = $1
ORDER BY data_captura ASC
LIMIT $2;`

	rows, err := s.pool.Query(ctx, pendingJobsQuery, JobStatusPending, limit)
	if err != nil {
		return nil, fmt.Errorf("query pending jobs: %w", err)
	}
	defer rows.Close()

	pendingJobs := make([]PendingJob, 0)
	for rows.Next() {
		var job PendingJob
		if err := rows.Scan(&job.ID, &job.Source, &job.SearchTerm, &job.Title, &job.Company, &job.Description, &job.ApplyURL); err != nil {
			return nil, fmt.Errorf("scan pending job: %w", err)
		}
		pendingJobs = append(pendingJobs, job)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate pending jobs: %w", err)
	}

	return pendingJobs, nil
}

func (s *Store) MarkJobProcessed(ctx context.Context, jobID string, source string, review JobReview, applicationLink string) error {
	const processedQuery = `
UPDATE vagas
SET status_processamento = $3,
	justificativa = $4,
	titulo_vaga = $5,
	empresa = $6,
	link_aplicacao = $7,
	compatibilidade = $8,
	data_processamento = NOW()
WHERE id_vaga = $1 AND fonte = $2;`

	if _, err := s.pool.Exec(
		ctx,
		processedQuery,
		jobID,
		source,
		JobStatusProcessed,
		review.Justification,
		review.JobTitle,
		review.Company,
		applicationLink,
		review.Compatibility,
	); err != nil {
		return fmt.Errorf("mark job %s/%s as processed: %w", source, jobID, err)
	}

	return nil
}

func (s *Store) MarkJobErro(ctx context.Context, jobID string, source string, justification string) error {
	const erroQuery = `
UPDATE vagas
SET status_processamento = $3,
	justificativa = $4,
	data_processamento = NOW()
WHERE id_vaga = $1 AND fonte = $2;`

	if _, err := s.pool.Exec(ctx, erroQuery, jobID, source, JobStatusErro, justification); err != nil {
		return fmt.Errorf("mark job %s/%s as erro: %w", source, jobID, err)
	}

	return nil
}