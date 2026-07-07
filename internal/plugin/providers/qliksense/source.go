// +marmot:name=Qlik Sense
// +marmot:description=Discovers Qlik Sense analytics apps and sheets as dashboard assets.
// +marmot:status=experimental
// +marmot:features=Assets, Lineage
package qliksense

//go:generate go run ../../../docgen/cmd/main.go

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/marmotdata/marmot/internal/core/asset"
	"github.com/marmotdata/marmot/internal/core/lineage"
	"github.com/marmotdata/marmot/internal/mrn"
	"github.com/marmotdata/marmot/internal/plugin"
	"github.com/rs/zerolog/log"
)

// Config for the Qlik Sense plugin.
// +marmot:config
type Config struct {
	plugin.BaseConfig `json:",inline"`

	Host       string `json:"host" description:"Qlik Sense host URL (e.g., https://tenant.region.qlikcloud.com or https://qlik.example.com)" validate:"required,url"`
	Deployment string `json:"deployment" description:"Deployment type: cloud or enterprise" default:"cloud"`

	APIKey string `json:"api_key" label:"API Key" description:"API key or OAuth bearer token for Qlik Cloud" sensitive:"true"`

	UserDirectory string `json:"user_directory" description:"User directory for Qlik Sense Enterprise (e.g., Internal)"`
	UserID        string `json:"user_id" description:"User ID for Qlik Sense Enterprise API calls"`
	VirtualProxy  string `json:"virtual_proxy" description:"Virtual proxy prefix for enterprise deployments (e.g., virtualproxy/myvp)"`

	DiscoverApps   bool `json:"discover_apps" label:"Discover Apps" description:"Discover Qlik apps as Dashboard assets" default:"true"`
	DiscoverSheets bool `json:"discover_sheets" description:"Discover sheets within apps (supported on enterprise via QRS)" default:"false"`
}

// +marmot:example-config
var _ = `
host: "https://your-tenant.region.qlikcloud.com"
deployment: "cloud"
api_key: "${QLIK_API_KEY}"
discover_apps: true
discover_sheets: false
filter:
  include:
    - "^sales.*"
tags:
  - "qlik"
  - "bi"
`

// Source implements the Qlik Sense plugin.
type Source struct {
	config *Config
	client *Client
}

// Validate validates and normalizes the plugin configuration.
func (s *Source) Validate(rawConfig plugin.RawPluginConfig) (plugin.RawPluginConfig, error) {
	config, err := plugin.UnmarshalPluginConfig[Config](rawConfig)
	if err != nil {
		return nil, fmt.Errorf("unmarshaling config: %w", err)
	}

	config.Host = strings.TrimSuffix(config.Host, "/")
	config.Deployment = strings.ToLower(strings.TrimSpace(config.Deployment))
	if config.Deployment == "" {
		config.Deployment = "cloud"
	}
	if config.Deployment != "cloud" && config.Deployment != "enterprise" {
		return nil, fmt.Errorf("deployment must be either cloud or enterprise")
	}

	if config.Deployment == "cloud" && config.APIKey == "" {
		return nil, fmt.Errorf("api_key is required for Qlik Cloud")
	}
	if config.Deployment == "enterprise" {
		if config.UserDirectory == "" || config.UserID == "" {
			return nil, fmt.Errorf("user_directory and user_id are required for Qlik Sense Enterprise")
		}
		if config.APIKey == "" {
			return nil, fmt.Errorf("api_key is required for Qlik Sense Enterprise")
		}
	}

	if err := plugin.ValidateStruct(config); err != nil {
		return nil, err
	}

	s.config = config
	return rawConfig, nil
}

// Discover discovers Qlik Sense apps and optional sheets.
func (s *Source) Discover(ctx context.Context, rawConfig plugin.RawPluginConfig) (*plugin.DiscoveryResult, error) {
	config, err := plugin.UnmarshalPluginConfig[Config](rawConfig)
	if err != nil {
		return nil, fmt.Errorf("unmarshaling config: %w", err)
	}
	s.config = config
	s.config.Host = strings.TrimSuffix(s.config.Host, "/")

	s.client = NewClient(ClientConfig{
		BaseURL:       s.config.Host,
		Deployment:    s.config.Deployment,
		APIKey:        s.config.APIKey,
		UserDirectory: s.config.UserDirectory,
		UserID:        s.config.UserID,
		VirtualProxy:  s.config.VirtualProxy,
	})

	var assets []asset.Asset
	var lineages []lineage.LineageEdge

	if !s.config.DiscoverApps {
		return &plugin.DiscoveryResult{Assets: assets, Lineage: lineages}, nil
	}

	if s.client.isCloud() {
		appAssets, appLineages, err := s.discoverCloudApps(ctx)
		if err != nil {
			return nil, fmt.Errorf("discovering Qlik Cloud apps: %w", err)
		}
		assets = append(assets, appAssets...)
		lineages = append(lineages, appLineages...)
	} else {
		appAssets, appLineages, err := s.discoverEnterpriseApps(ctx)
		if err != nil {
			return nil, fmt.Errorf("discovering Qlik Enterprise apps: %w", err)
		}
		assets = append(assets, appAssets...)
		lineages = append(lineages, appLineages...)
	}

	log.Info().
		Int("assets", len(assets)).
		Int("lineages", len(lineages)).
		Str("deployment", s.config.Deployment).
		Msg("Qlik Sense discovery completed")

	return &plugin.DiscoveryResult{
		Assets:  assets,
		Lineage: lineages,
	}, nil
}

func (s *Source) discoverCloudApps(ctx context.Context) ([]asset.Asset, []lineage.LineageEdge, error) {
	items, err := s.client.ListCloudApps(ctx)
	if err != nil {
		return nil, nil, err
	}

	var assets []asset.Asset
	for _, item := range items {
		if item.ResourceID == "" {
			continue
		}
		assets = append(assets, s.createCloudAppAsset(item))
	}

	if s.config.DiscoverSheets {
		log.Warn().Msg("Sheet discovery is not yet supported for Qlik Cloud via REST; use enterprise deployment or disable discover_sheets")
	}

	return assets, nil, nil
}

func (s *Source) discoverEnterpriseApps(ctx context.Context) ([]asset.Asset, []lineage.LineageEdge, error) {
	apps, err := s.client.ListEnterpriseApps(ctx)
	if err != nil {
		return nil, nil, err
	}

	var assets []asset.Asset
	var lineages []lineage.LineageEdge

	for _, app := range apps {
		if app.ID == "" {
			continue
		}

		assets = append(assets, s.createEnterpriseAppAsset(app))
		appMRN := mrn.New("Dashboard", providerName, app.ID)

		if s.config.DiscoverSheets {
			sheetAssets, sheetLineages, err := s.discoverEnterpriseSheets(ctx, app, appMRN)
			if err != nil {
				log.Warn().Err(err).Str("app_id", app.ID).Str("app_name", app.Name).Msg("Failed to discover sheets")
				continue
			}
			assets = append(assets, sheetAssets...)
			lineages = append(lineages, sheetLineages...)
		}
	}

	return assets, lineages, nil
}

func (s *Source) discoverEnterpriseSheets(ctx context.Context, app EnterpriseApp, appMRN string) ([]asset.Asset, []lineage.LineageEdge, error) {
	sheets, err := s.client.ListEnterpriseSheets(ctx, app.ID)
	if err != nil {
		return nil, nil, err
	}

	var assets []asset.Asset
	var lineages []lineage.LineageEdge

	for _, sheet := range sheets {
		sheetID := sheet.EngineObjectID
		if sheetID == "" {
			sheetID = sheet.ID
		}
		if sheetID == "" {
			continue
		}

		assets = append(assets, s.createEnterpriseSheetAsset(app, sheet))
		sheetMRN := mrn.New("Dashboard", providerName, fmt.Sprintf("%s/%s", app.ID, sheetID))
		lineages = append(lineages, lineage.LineageEdge{
			Source: appMRN,
			Target: sheetMRN,
			Type:   "CONTAINS",
		})
	}

	return assets, lineages, nil
}

func (s *Source) createCloudAppAsset(item Item) asset.Asset {
	name := item.Name
	if name == "" {
		name = item.ResourceID
	}

	mrnValue := mrn.New("Dashboard", providerName, item.ResourceID)

	fields := QlikAppFields{
		AppID:           item.ResourceID,
		Description:     item.Description,
		OwnerID:         item.OwnerID,
		SpaceID:         item.SpaceID,
		ResourceType:    item.ResourceType,
		ResourceUpdated: item.ResourceUpdated,
		ResourceReload:  item.ReloadStatus,
	}
	metadata := plugin.MapToMetadata(fields)
	processedTags := append([]string{}, s.config.Tags...)
	for _, tag := range item.Meta.Tags {
		if tag.Name != "" {
			processedTags = append(processedTags, tag.Name)
		}
	}
	processedTags = plugin.InterpolateTags(processedTags, metadata)

	var description *string
	if item.Description != "" {
		description = &item.Description
	}

	var externalLinks []asset.ExternalLink
	if item.Links.Open.Href != "" {
		externalLinks = append(externalLinks, asset.ExternalLink{
			Name: "Open in Qlik",
			URL:  item.Links.Open.Href,
		})
	}

	return asset.Asset{
		Name:          &name,
		MRN:           &mrnValue,
		Type:          "Dashboard",
		Providers:     []string{providerName},
		Description:   description,
		Metadata:      metadata,
		Tags:          processedTags,
		ExternalLinks: externalLinks,
		Sources: []asset.AssetSource{{
			Name:       providerName,
			LastSyncAt: time.Now(),
			Properties: metadata,
			Priority:   1,
		}},
	}
}

func (s *Source) createEnterpriseAppAsset(app EnterpriseApp) asset.Asset {
	name := app.Name
	if name == "" {
		name = app.ID
	}

	mrnValue := mrn.New("Dashboard", providerName, app.ID)

	streamName := ""
	if app.Stream != nil {
		streamName = app.Stream.Name
	}

	fields := QlikAppFields{
		AppID:       app.ID,
		Published:   app.Published,
		StreamName:  streamName,
		ResourceUpdated: app.PublishTime,
	}
	metadata := plugin.MapToMetadata(fields)
	processedTags := plugin.InterpolateTags(s.config.Tags, metadata)

	return asset.Asset{
		Name:        &name,
		MRN:         &mrnValue,
		Type:        "Dashboard",
		Providers:   []string{providerName},
		Metadata:    metadata,
		Tags:        processedTags,
		Sources: []asset.AssetSource{{
			Name:       providerName,
			LastSyncAt: time.Now(),
			Properties: metadata,
			Priority:   1,
		}},
	}
}

func (s *Source) createEnterpriseSheetAsset(app EnterpriseApp, sheet EnterpriseSheet) asset.Asset {
	name := sheet.Name
	if name == "" {
		name = sheet.EngineObjectID
	}

	sheetID := sheet.EngineObjectID
	if sheetID == "" {
		sheetID = sheet.ID
	}

	mrnValue := mrn.New("Dashboard", providerName, fmt.Sprintf("%s/%s", app.ID, sheetID))

	fields := QlikSheetFields{
		SheetID:        sheetID,
		AppID:          app.ID,
		AppName:        app.Name,
		EngineObjectID: sheet.EngineObjectID,
		ObjectType:     sheet.ObjectType,
		Published:      sheet.Published,
	}
	metadata := plugin.MapToMetadata(fields)
	processedTags := plugin.InterpolateTags(s.config.Tags, metadata)

	return asset.Asset{
		Name:      &name,
		MRN:       &mrnValue,
		Type:      "Dashboard",
		Providers: []string{providerName},
		Metadata:  metadata,
		Tags:      processedTags,
		Sources: []asset.AssetSource{{
			Name:       providerName,
			LastSyncAt: time.Now(),
			Properties: metadata,
			Priority:   1,
		}},
	}
}

func init() {
	meta := plugin.PluginMeta{
		ID:          "qliksense",
		Name:        "Qlik Sense",
		Description: "Discovers Qlik Sense analytics apps and sheets as dashboard assets",
		Icon:        "qliksense",
		Category:    "analytics",
		ConfigSpec:  plugin.GenerateConfigSpec(Config{}),
	}

	if err := plugin.GetRegistry().Register(meta, &Source{}); err != nil {
		log.Fatal().Err(err).Msg("Failed to register Qlik Sense plugin")
	}
}
