package postgresql

import (
	"database/sql"
	"testing"

	"github.com/marmotdata/marmot/internal/plugin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSource_Validate(t *testing.T) {
	tests := []struct {
		name        string
		config      plugin.RawPluginConfig
		wantErr     bool
		errContains string
	}{
		{
			name: "valid config",
			config: plugin.RawPluginConfig{
				"host":     "localhost",
				"user":     "postgres",
				"password": "secret",
			},
			wantErr: false,
		},
		{
			name: "valid config with specific databases",
			config: plugin.RawPluginConfig{
				"host":      "localhost",
				"user":      "postgres",
				"password":  "secret",
				"databases": []interface{}{"analytics", "reporting"},
			},
			wantErr: false,
		},
		{
			name: "missing host",
			config: plugin.RawPluginConfig{
				"user":     "postgres",
				"password": "secret",
			},
			wantErr:     true,
			errContains: "host",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := &Source{}
			_, err := s.Validate(tt.config)

			if tt.wantErr {
				require.Error(t, err)
				if tt.errContains != "" {
					assert.Contains(t, err.Error(), tt.errContains)
				}
				return
			}

			require.NoError(t, err)
		})
	}
}

func TestSource_ValidateNormalizesDatabases(t *testing.T) {
	s := &Source{}
	_, err := s.Validate(plugin.RawPluginConfig{
		"host":      "localhost",
		"user":      "postgres",
		"password":  "secret",
		"databases": []interface{}{" analytics ", "", "reporting"},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"analytics", "reporting"}, s.config.Databases)
}

func TestPostgresEstimatedRowCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		value   sql.NullFloat64
		want    int64
		wantOK  bool
	}{
		{name: "valid estimate", value: sql.NullFloat64{Float64: 42, Valid: true}, want: 42, wantOK: true},
		{name: "unknown planner stats", value: sql.NullFloat64{Float64: -1, Valid: true}, wantOK: false},
		{name: "missing value", value: sql.NullFloat64{Valid: false}, wantOK: false},
		{name: "empty table", value: sql.NullFloat64{Float64: 0, Valid: true}, want: 0, wantOK: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := postgresEstimatedRowCount(tt.value)
			assert.Equal(t, tt.wantOK, ok)
			if ok {
				assert.Equal(t, tt.want, got)
			}
		})
	}
}

func TestSource_ValidateDefaults(t *testing.T) {
	s := &Source{}
	_, err := s.Validate(plugin.RawPluginConfig{
		"host": "localhost",
		"user": "postgres",
	})
	require.NoError(t, err)

	assert.Equal(t, 5432, s.config.Port)
	assert.Equal(t, "disable", s.config.SSLMode)
	assert.True(t, s.config.IncludeDatabases)
	assert.Nil(t, s.config.Databases)
}
