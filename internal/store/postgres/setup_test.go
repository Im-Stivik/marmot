package postgres

import (
	"testing"

	"github.com/jackc/tern/v2/migrate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPrepareMigrationSQLStripsConcurrentlyAndCRLF(t *testing.T) {
	t.Parallel()

	input := "---- tern: disable-tx ----\r\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx_test ON assets(id);\r\nDROP INDEX CONCURRENTLY IF EXISTS idx_test;\r\nREFRESH MATERIALIZED VIEW CONCURRENTLY foo;\r\n"
	got := prepareMigrationSQL(input)

	assert.NotContains(t, got, "\r")
	assert.NotContains(t, got, "CONCURRENTLY")
	assert.Contains(t, got, "---- tern: disable-tx ----\n")
	assert.Contains(t, got, "CREATE INDEX IF NOT EXISTS idx_test")
	assert.Contains(t, got, "DROP INDEX IF EXISTS idx_test")
	assert.Contains(t, got, "REFRESH MATERIALIZED VIEW foo")
}

func TestPrepareMigrationsMutatesMigratorSQL(t *testing.T) {
	t.Parallel()

	m := &migrate.Migrator{
		Migrations: []*migrate.Migration{
			{
				Sequence: 32,
				Name:     "000032_optimise_performance.sql",
				UpSQL:    "---- tern: disable-tx ----\r\nCREATE INDEX CONCURRENTLY IF NOT EXISTS idx_test ON assets(id);\r\n",
				DownSQL:  "---- tern: disable-tx ----\r\nDROP INDEX CONCURRENTLY IF EXISTS idx_test;\r\n",
			},
		},
	}

	prepareMigrations(m)

	require.NotContains(t, m.Migrations[0].UpSQL, "CONCURRENTLY")
	require.NotContains(t, m.Migrations[0].DownSQL, "CONCURRENTLY")
	require.NotContains(t, m.Migrations[0].UpSQL, "\r")
}
