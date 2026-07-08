package postgres

import (
	"testing"

	"github.com/jackc/tern/v2/migrate"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNormalizeMigrationLineEndingsEnablesDisableTx(t *testing.T) {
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

	// Before normalization, tern's $ anchor fails on CRLF.
	require.Contains(t, m.Migrations[0].UpSQL, "\r\n")

	normalizeMigrationLineEndings(m)

	assert.NotContains(t, m.Migrations[0].UpSQL, "\r")
	assert.NotContains(t, m.Migrations[0].DownSQL, "\r")
	assert.Contains(t, m.Migrations[0].UpSQL, "---- tern: disable-tx ----\n")
	assert.Contains(t, m.Migrations[0].DownSQL, "---- tern: disable-tx ----\n")
}
