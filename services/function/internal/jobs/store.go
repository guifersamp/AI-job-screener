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
	ADD COLUMN IF NOT EXISTS fonte TEXT NOT NULL DEFAULT 'linkedin';`

	// id_vaga alone stopped being globally unique once a second source
	// (Jobicy) joined LinkedIn — an ID from one source could collide with
	// an ID from another. This promotes the primary key to (fonte, id_vaga)
	// no matter what it looked like before; on an already-migrated database
	// it finds vagas_pkey_fonte_id and does nothing.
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

	if _, err := s.pool.Exec(ctx, createTableQuery); err != nil {
		return fmt.Errorf("ensure vagas table: %w", err)
	}

	if _, err := s.pool.Exec(ctx, alterTableQuery); err != nil {
		return fmt.Errorf("ensure vagas columns: %w", err)
	}

	if _, err := s.pool.Exec(ctx, migratePrimaryKeyQuery); err != nil {
		return fmt.Errorf("migrate vagas primary key: %w", err)
	}

	return nil
}

func (s *Store) SaveJobsToDatabase(ctx context.Context, jobs []CapturedJob) (int64, error) {
	if len(jobs) == 0 {
		return 0, nil
	}

	const insertJobQuery = `
INSERT INTO vagas (id_vaga, fonte, termo_busca, titulo_vaga, empresa, descricao, link_aplicacao, status_processamento, data_captura)
VALUES ($1, $2, $3, $4, $5, $6, $7, 'PENDENTE', NOW())
ON CONFLICT (fonte, id_vaga) DO NOTHING;`

	var inserted int64
	for _, job := range jobs {
		commandTag, err := s.pool.Exec(
			ctx,
			insertJobQuery,
			job.ExternalID,
			job.Source,
			job.SearchTerm,
			nullableString(job.Title),
			nullableString(job.Company),
			nullableString(job.DescriptionHTML),
			nullableString(job.ApplyURL),
		)
		if err != nil {
			return inserted, fmt.Errorf("insert job %s/%s: %w", job.Source, job.ExternalID, err)
		}
		inserted += commandTag.RowsAffected()
	}

	return inserted, nil
}

// nullableString turns an empty capture field into SQL NULL instead of an
// empty string, so "not known yet" (LinkedIn at capture time) stays
// distinguishable from "known and empty".
func nullableString(value string) *string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}

	return &trimmed
}