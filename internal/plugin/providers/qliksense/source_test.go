package qliksense

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
			name: "valid cloud config",
			config: plugin.RawPluginConfig{
				"host":    "https://tenant.region.qlikcloud.com",
				"api_key": "test-api-key",
			},
			wantErr: false,
		},
		{
			name: "valid enterprise config",
			config: plugin.RawPluginConfig{
				"host":            "https://qlik.example.com",
				"deployment":      "enterprise",
				"api_key":         "test-jwt",
				"user_directory":  "Internal",
				"user_id":         "sa_api",
				"virtual_proxy":   "virtualproxy/myvp",
			},
			wantErr: false,
		},
		{
			name: "missing host",
			config: plugin.RawPluginConfig{
				"api_key": "test-api-key",
			},
			wantErr:     true,
			errContains: "host",
		},
		{
			name: "missing cloud api key",
			config: plugin.RawPluginConfig{
				"host": "https://tenant.region.qlikcloud.com",
			},
			wantErr:     true,
			errContains: "api_key is required",
		},
		{
			name: "missing enterprise user",
			config: plugin.RawPluginConfig{
				"host":       "https://qlik.example.com",
				"deployment": "enterprise",
				"api_key":    "test-jwt",
			},
			wantErr:     true,
			errContains: "user_directory and user_id are required",
		},
		{
			name: "invalid deployment",
			config: plugin.RawPluginConfig{
				"host":       "https://qlik.example.com",
				"deployment": "on-prem",
				"api_key":    "test-key",
			},
			wantErr:     true,
			errContains: "deployment must be either cloud or enterprise",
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
			} else {
				require.NoError(t, err)
			}
		})
	}
}

func TestSource_DiscoverCloud(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer test-api-key", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/api/v1/items":
			assert.Equal(t, "app", r.URL.Query().Get("resourceType"))
			response := itemsResponse{
				Data: []Item{
					{
						ID:           "item-1",
						Name:         "Sales Dashboard",
						Description:  "Executive sales overview",
						ResourceID:   "app-abc-123",
						ResourceType: "app",
						OwnerID:      "owner-1",
						SpaceID:      "space-1",
						Links: ItemLinks{
							Open: struct {
								Href string `json:"href"`
							}{Href: "https://tenant.qlikcloud.com/sense/app/app-abc-123"},
						},
						Meta: ItemMeta{
							Tags: []struct {
								Name string `json:"name"`
							}{{Name: "sales"}},
						},
					},
					{
						Name:       "Ignored App",
						ResourceID: "",
					},
				},
			}
			_ = json.NewEncoder(w).Encode(response)
		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	s := &Source{}
	config := plugin.RawPluginConfig{
		"host":          server.URL,
		"api_key":       "test-api-key",
		"discover_apps": true,
		"tags":          []string{"qlik"},
	}

	_, err := s.Validate(config)
	require.NoError(t, err)

	result, err := s.Discover(context.Background(), config)
	require.NoError(t, err)
	require.Len(t, result.Assets, 1)

	asset := result.Assets[0]
	require.NotNil(t, asset.Name)
	assert.Equal(t, "Sales Dashboard", *asset.Name)
	assert.Equal(t, "Dashboard", asset.Type)
	assert.Equal(t, []string{providerName}, asset.Providers)
	require.NotNil(t, asset.MRN)
	assert.Equal(t, "mrn://dashboard/qlik sense/app-abc-123", *asset.MRN)
	require.NotNil(t, asset.Description)
	assert.Equal(t, "Executive sales overview", *asset.Description)
	assert.Contains(t, asset.Tags, "qlik")
	assert.Contains(t, asset.Tags, "sales")
	require.Len(t, asset.ExternalLinks, 1)
	assert.Equal(t, "Open in Qlik", asset.ExternalLinks[0].Name)
}

func TestSource_DiscoverEnterprise(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer enterprise-token", r.Header.Get("Authorization"))
		assert.Equal(t, "UserDirectory=Internal;UserId=sa_api", r.Header.Get("X-Qlik-User"))
		w.Header().Set("Content-Type", "application/json")

		switch r.URL.Path {
		case "/virtualproxy/myvp/qrs/app/hublist/full":
			apps := []EnterpriseApp{
				{
					ID:        "app-1",
					Name:      "Operations Monitor",
					Published: true,
					Stream: &struct {
						Name string `json:"name"`
					}{Name: "Monitoring"},
				},
			}
			_ = json.NewEncoder(w).Encode(apps)

		case "/virtualproxy/myvp/qrs/app/object/full":
			assert.Contains(t, r.URL.RawQuery, "objectType+eq+%27sheet%27")
			sheets := []EnterpriseSheet{
				{
					ID:             "qrs-sheet-1",
					Name:           "Overview",
					ObjectType:     "sheet",
					EngineObjectID: "sheet-engine-1",
					Published:      true,
					App: &struct {
						ID string `json:"id"`
					}{ID: "app-1"},
				},
			}
			_ = json.NewEncoder(w).Encode(sheets)

		default:
			http.NotFound(w, r)
		}
	}))
	defer server.Close()

	s := &Source{}
	config := plugin.RawPluginConfig{
		"host":            server.URL,
		"deployment":      "enterprise",
		"api_key":         "enterprise-token",
		"user_directory":  "Internal",
		"user_id":         "sa_api",
		"virtual_proxy":   "virtualproxy/myvp",
		"discover_apps":   true,
		"discover_sheets": true,
	}

	_, err := s.Validate(config)
	require.NoError(t, err)

	result, err := s.Discover(context.Background(), config)
	require.NoError(t, err)
	require.Len(t, result.Assets, 2)
	require.Len(t, result.Lineage, 1)

	assert.Equal(t, "Operations Monitor", *result.Assets[0].Name)
	assert.Equal(t, "Overview", *result.Assets[1].Name)
	assert.Equal(t, "CONTAINS", result.Lineage[0].Type)
	assert.Equal(t, "mrn://dashboard/qlik sense/app-1", result.Lineage[0].Source)
	assert.Equal(t, "mrn://dashboard/qlik sense/app-1-sheet-engine-1", result.Lineage[0].Target)
}

func TestSource_DiscoverWithFilter(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		response := itemsResponse{
			Data: []Item{
				{ID: "1", Name: "Sales Dashboard", ResourceID: "app-1", ResourceType: "app"},
				{ID: "2", Name: "HR Dashboard", ResourceID: "app-2", ResourceType: "app"},
			},
		}
		_ = json.NewEncoder(w).Encode(response)
	}))
	defer server.Close()

	config := plugin.RawPluginConfig{
		"host":          server.URL,
		"api_key":       "test-api-key",
		"discover_apps": true,
		"filter": map[string]interface{}{
			"include": []interface{}{"^Sales.*"},
			"exclude": []interface{}{},
		},
	}

	s := &Source{}
	_, err := s.Validate(config)
	require.NoError(t, err)

	result, err := s.Discover(context.Background(), config)
	require.NoError(t, err)

	plugin.FilterDiscoveryResult(result, config)
	require.Len(t, result.Assets, 1)
	assert.Equal(t, "Sales Dashboard", *result.Assets[0].Name)
}
