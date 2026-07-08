package airflow

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const apiBasePath = "/api/v2"

// DAG represents an Airflow DAG from the REST API v2.
type DAG struct {
	DagID                       string  `json:"dag_id"`
	DagDisplayName              string  `json:"dag_display_name,omitempty"`
	Description                 *string `json:"description"`
	Fileloc                     string  `json:"fileloc"`
	RelativeFileloc             *string `json:"relative_fileloc,omitempty"`
	IsPaused                    bool    `json:"is_paused"`
	IsStale                     bool    `json:"is_stale"`
	LastParsedTime              *string `json:"last_parsed_time"`
	LastExpired                 *string `json:"last_expired"`
	BundleName                  *string `json:"bundle_name,omitempty"`
	BundleVersion               *string `json:"bundle_version,omitempty"`
	Owners                      []string `json:"owners"`
	Tags                        []Tag   `json:"tags"`
	TimetableSummary            *string `json:"timetable_summary"`
	TimetableDescription        *string `json:"timetable_description"`
	NextDagrunLogicalDate       *string `json:"next_dagrun_logical_date"`
	NextDagrunDataIntervalStart *string `json:"next_dagrun_data_interval_start"`
	MaxActiveRuns               *int    `json:"max_active_runs"`
	MaxActiveTasks              int     `json:"max_active_tasks"`
	HasTaskConcur               bool    `json:"has_task_concurrency_limits"`
	HasImportErrors             bool    `json:"has_import_errors"`
}

// Tag represents a DAG tag.
type Tag struct {
	Name string `json:"name"`
}

// DAGCollection represents the API response for listing DAGs.
type DAGCollection struct {
	DAGs       []DAG `json:"dags"`
	TotalCount int   `json:"total_entries"`
}

// Task represents an Airflow task from the REST API v2.
type Task struct {
	TaskID              string                 `json:"task_id"`
	TaskDisplayName     string                 `json:"task_display_name,omitempty"`
	OperatorName        string                 `json:"operator_name"`
	Pool                string                 `json:"pool"`
	PoolSlots           int                    `json:"pool_slots"`
	ExecutionTimeout    *TimeDelta             `json:"execution_timeout"`
	TriggerRule         string                 `json:"trigger_rule"`
	Retries             int                    `json:"retries"`
	RetryDelay          *TimeDelta             `json:"retry_delay"`
	RetryExponentialBac float64                `json:"retry_exponential_backoff"`
	PriorityWeight      int                    `json:"priority_weight"`
	Weight              string                 `json:"weight_rule"`
	Queue               string                 `json:"queue"`
	DownstreamTaskIDs   []string               `json:"downstream_task_ids"`
	DependsOnPast       bool                   `json:"depends_on_past"`
	WaitForDownstream   bool                   `json:"wait_for_downstream"`
	StartDate           *string                `json:"start_date"`
	EndDate             *string                `json:"end_date"`
	UIColor             string                 `json:"ui_color"`
	UIFgcolor           string                 `json:"ui_fgcolor"`
	TemplateFields      []string               `json:"template_fields"`
	Params              map[string]interface{} `json:"params,omitempty"`
}

// TimeDelta represents a duration value in the Airflow API v2.
type TimeDelta struct {
	Days         int     `json:"days"`
	Seconds      int     `json:"seconds"`
	Microseconds int     `json:"microseconds"`
	Type         *string `json:"__type,omitempty"`
}

// TaskCollection represents the API response for listing tasks.
type TaskCollection struct {
	Tasks      []Task `json:"tasks"`
	TotalCount int    `json:"total_entries"`
}

// DAGRun represents an Airflow DAG run from the REST API v2.
type DAGRun struct {
	DagRunID          string                 `json:"dag_run_id"`
	DagID             string                 `json:"dag_id"`
	LogicalDate       *string                `json:"logical_date"`
	StartDate         *string                `json:"start_date"`
	EndDate           *string                `json:"end_date"`
	DataIntervalStart *string                `json:"data_interval_start"`
	DataIntervalEnd   *string                `json:"data_interval_end"`
	RunAfter          string                 `json:"run_after"`
	LastSchedulingDec *string                `json:"last_scheduling_decision"`
	RunType           string                 `json:"run_type"`
	State             string                 `json:"state"`
	Conf              map[string]interface{} `json:"conf"`
	Note              *string                `json:"note"`
}

// DAGRunCollection represents the API response for listing DAG runs.
type DAGRunCollection struct {
	DagRuns    []DAGRun `json:"dag_runs"`
	TotalCount *int     `json:"total_entries"`
}

// Asset represents an Airflow Asset from the REST API v2 (formerly Dataset).
type Asset struct {
	ID             int                    `json:"id"`
	Name           string                 `json:"name"`
	URI            string                 `json:"uri"`
	Group          string                 `json:"group"`
	Extra          map[string]interface{} `json:"extra"`
	CreatedAt      string                 `json:"created_at"`
	UpdatedAt      string                 `json:"updated_at"`
	ScheduledDags  []DagRef               `json:"scheduled_dags"`
	ProducingTasks []TaskRef              `json:"producing_tasks"`
}

// DagRef represents a reference to a DAG.
type DagRef struct {
	DagID string `json:"dag_id"`
}

// TaskRef represents a reference to a task.
type TaskRef struct {
	DagID  string `json:"dag_id"`
	TaskID string `json:"task_id"`
}

// AssetCollection represents the API response for listing assets.
type AssetCollection struct {
	Assets     []Asset `json:"assets"`
	TotalCount int     `json:"total_entries"`
}

// AssetEvent represents an asset event from the REST API v2.
type AssetEvent struct {
	ID             int                    `json:"id"`
	AssetID        int                    `json:"asset_id"`
	URI            *string                `json:"uri"`
	SourceDagID    *string                `json:"source_dag_id"`
	SourceTaskID   *string                `json:"source_task_id"`
	SourceRunID    *string                `json:"source_run_id"`
	SourceMapIndex int                    `json:"source_map_index"`
	CreatedDagruns []DagRef               `json:"created_dagruns"`
	Timestamp      string                 `json:"timestamp"`
	Extra          map[string]interface{} `json:"extra"`
}

// AssetEventCollection represents the API response for listing asset events.
type AssetEventCollection struct {
	AssetEvents []AssetEvent `json:"asset_events"`
	TotalCount  int          `json:"total_entries"`
}

// APIError represents an error response from the Airflow API v2.
type APIError struct {
	Detail interface{} `json:"detail"`
}

// ClientConfig holds configuration for the Airflow API client.
type ClientConfig struct {
	BaseURL       string
	Username      string
	Password      string
	APIToken      string
	Timeout       time.Duration
	TLSSkipVerify bool
	CACertPath    string
	CACertDirs    []string
}

// Client is an Airflow REST API v2 client.
type Client struct {
	baseURL    string
	httpClient *http.Client
	username   string
	password   string
	apiToken   string
}

// NewClient creates a new Airflow API client.
func NewClient(config ClientConfig) (*Client, error) {
	timeout := config.Timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	httpClient := &http.Client{Timeout: timeout}
	useHTTPS := strings.HasPrefix(strings.ToLower(config.BaseURL), "https://")
	if useHTTPS || config.TLSSkipVerify || config.CACertPath != "" || len(config.CACertDirs) > 0 {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		tlsConfig, err := configureTLS(
			config.TLSSkipVerify,
			config.CACertPath,
			resolveCACertDirs(config.CACertDirs),
		)
		if err != nil {
			return nil, err
		}
		transport.TLSClientConfig = tlsConfig
		httpClient.Transport = transport
	}

	return &Client{
		baseURL:    strings.TrimSuffix(config.BaseURL, "/"),
		httpClient: httpClient,
		username:   config.Username,
		password:   config.Password,
		apiToken:   config.APIToken,
	}, nil
}

func configureTLS(tlsSkipVerify bool, caCertPath string, caCertDirs []string) (*tls.Config, error) {
	tlsConfig := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: tlsSkipVerify, //nolint:gosec // User-configured option
	}

	rootCAs, err := x509.SystemCertPool()
	if err != nil {
		rootCAs = x509.NewCertPool()
	}

	if caCertPath != "" {
		count, err := appendCertsFromPath(rootCAs, caCertPath)
		if err != nil {
			return nil, err
		}
		if count == 0 {
			return nil, fmt.Errorf("no CA certificates found at %s", caCertPath)
		}
	}

	for _, dir := range caCertDirs {
		if _, err := appendCertsFromPathIfExists(rootCAs, dir); err != nil {
			return nil, err
		}
	}

	if len(caCertDirs) > 0 || caCertPath != "" {
		tlsConfig.RootCAs = rootCAs
	}

	return tlsConfig, nil
}

func resolveCACertDirs(configured []string) []string {
	seen := make(map[string]struct{}, len(configured)+4)
	dirs := make([]string, 0, len(configured)+4)

	add := func(path string) {
		path = strings.TrimSpace(path)
		if path == "" {
			return
		}
		if _, ok := seen[path]; ok {
			return
		}
		seen[path] = struct{}{}
		dirs = append(dirs, path)
	}

	for _, dir := range configured {
		add(dir)
	}

	if sslCertDir := os.Getenv("SSL_CERT_DIR"); sslCertDir != "" {
		for _, dir := range splitSSLCertDir(sslCertDir) {
			add(dir)
		}
	}

	add("/etc/ssl/custom-root-ca")
	add("/etc/ssl/custom-inter-ca")

	return dirs
}

func splitSSLCertDir(value string) []string {
	if strings.Contains(value, ":") {
		parts := strings.Split(value, ":")
		dirs := make([]string, 0, len(parts))
		for _, part := range parts {
			part = strings.TrimSpace(part)
			if part != "" {
				dirs = append(dirs, part)
			}
		}
		return dirs
	}

	return filepath.SplitList(value)
}

func appendCertsFromPathIfExists(pool *x509.CertPool, path string) (int, error) {
	_, err := os.Stat(path)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("reading CA certificate path %s: %w", path, err)
	}

	return appendCertsFromPath(pool, path)
}

func appendCertsFromPath(pool *x509.CertPool, path string) (int, error) {
	info, err := os.Stat(path)
	if err != nil {
		return 0, fmt.Errorf("reading CA certificate path %s: %w", path, err)
	}

	if info.IsDir() {
		return appendCertsFromDir(pool, path)
	}

	if err := appendCertsFromFile(pool, path); err != nil {
		return 0, err
	}

	return 1, nil
}

func appendCertsFromDir(pool *x509.CertPool, dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0, fmt.Errorf("reading CA certificate directory %s: %w", dir, err)
	}

	loaded := 0
	for _, entry := range entries {
		certPath := filepath.Join(dir, entry.Name())
		if entry.IsDir() {
			count, err := appendCertsFromDir(pool, certPath)
			if err != nil {
				return loaded, err
			}
			loaded += count
			continue
		}

		if err := appendCertsFromFile(pool, certPath); err != nil {
			return loaded, err
		}
		loaded++
	}

	return loaded, nil
}

func appendCertsFromFile(pool *x509.CertPool, path string) error {
	cert, err := os.ReadFile(path)
	if err != nil {
		return fmt.Errorf("reading CA certificate %s: %w", path, err)
	}
	if !pool.AppendCertsFromPEM(cert) {
		return fmt.Errorf("failed to parse CA certificate at %s", path)
	}
	return nil
}

func (c *Client) apiPath(path string) string {
	return apiBasePath + path
}

// doRequest performs an HTTP request with authentication.
func (c *Client) doRequest(ctx context.Context, method, path string, query url.Values) ([]byte, error) {
	reqURL := c.baseURL + path
	if len(query) > 0 {
		reqURL = fmt.Sprintf("%s?%s", reqURL, query.Encode())
	}

	req, err := http.NewRequestWithContext(ctx, method, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}

	if c.apiToken != "" {
		req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", c.apiToken))
	} else if c.username != "" {
		req.SetBasicAuth(c.username, c.password)
	}

	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("executing request: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}

	if resp.StatusCode >= 400 {
		var apiErr APIError
		if err := json.Unmarshal(body, &apiErr); err == nil && apiErr.Detail != nil {
			return nil, fmt.Errorf("API error (status %d): %v", resp.StatusCode, apiErr.Detail)
		}
		return nil, fmt.Errorf("API error (status %d): %s", resp.StatusCode, string(body))
	}

	return body, nil
}

// ListDAGs returns all DAGs from Airflow.
func (c *Client) ListDAGs(ctx context.Context, onlyActive bool) ([]DAG, error) {
	var allDAGs []DAG
	limit := 100
	offset := 0

	for {
		query := url.Values{}
		query.Set("limit", fmt.Sprintf("%d", limit))
		query.Set("offset", fmt.Sprintf("%d", offset))

		if onlyActive {
			query.Set("paused", "false")
			query.Set("exclude_stale", "true")
		}

		body, err := c.doRequest(ctx, http.MethodGet, c.apiPath("/dags"), query)
		if err != nil {
			return nil, err
		}

		var collection DAGCollection
		if err := json.Unmarshal(body, &collection); err != nil {
			return nil, fmt.Errorf("parsing DAGs response: %w", err)
		}

		allDAGs = append(allDAGs, collection.DAGs...)

		if len(collection.DAGs) < limit {
			break
		}
		offset += limit
	}

	return allDAGs, nil
}

// GetDAG returns a specific DAG by ID.
func (c *Client) GetDAG(ctx context.Context, dagID string) (*DAG, error) {
	path := fmt.Sprintf("%s/dags/%s", apiBasePath, url.PathEscape(dagID))

	body, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}

	var dag DAG
	if err := json.Unmarshal(body, &dag); err != nil {
		return nil, fmt.Errorf("parsing DAG response: %w", err)
	}

	return &dag, nil
}

// ListTasks returns all tasks for a specific DAG.
func (c *Client) ListTasks(ctx context.Context, dagID string) ([]Task, error) {
	path := fmt.Sprintf("%s/dags/%s/tasks", apiBasePath, url.PathEscape(dagID))

	body, err := c.doRequest(ctx, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}

	var collection TaskCollection
	if err := json.Unmarshal(body, &collection); err != nil {
		return nil, fmt.Errorf("parsing tasks response: %w", err)
	}

	return collection.Tasks, nil
}

// ListDAGRuns returns DAG runs for a specific DAG within the specified number of days.
func (c *Client) ListDAGRuns(ctx context.Context, dagID string, days int) ([]DAGRun, error) {
	path := fmt.Sprintf("%s/dags/%s/dagRuns", apiBasePath, url.PathEscape(dagID))

	query := url.Values{}
	query.Set("limit", "100")
	query.Set("order_by", "-logical_date")

	if days > 0 {
		startDate := time.Now().AddDate(0, 0, -days).Format(time.RFC3339)
		query.Set("logical_date_gte", startDate)
	}

	body, err := c.doRequest(ctx, http.MethodGet, path, query)
	if err != nil {
		return nil, err
	}

	var collection DAGRunCollection
	if err := json.Unmarshal(body, &collection); err != nil {
		return nil, fmt.Errorf("parsing DAG runs response: %w", err)
	}

	return collection.DagRuns, nil
}

// ListAssets returns all assets from Airflow.
func (c *Client) ListAssets(ctx context.Context) ([]Asset, error) {
	var allAssets []Asset
	limit := 100
	offset := 0

	for {
		query := url.Values{}
		query.Set("limit", fmt.Sprintf("%d", limit))
		query.Set("offset", fmt.Sprintf("%d", offset))

		body, err := c.doRequest(ctx, http.MethodGet, c.apiPath("/assets"), query)
		if err != nil {
			return nil, err
		}

		var collection AssetCollection
		if err := json.Unmarshal(body, &collection); err != nil {
			return nil, fmt.Errorf("parsing assets response: %w", err)
		}

		allAssets = append(allAssets, collection.Assets...)

		if len(collection.Assets) < limit {
			break
		}
		offset += limit
	}

	return allAssets, nil
}

// GetAssetEvents returns events for a specific asset.
func (c *Client) GetAssetEvents(ctx context.Context, assetID int) ([]AssetEvent, error) {
	query := url.Values{}
	query.Set("asset_id", fmt.Sprintf("%d", assetID))
	query.Set("limit", "100")
	query.Set("order_by", "-timestamp")

	body, err := c.doRequest(ctx, http.MethodGet, c.apiPath("/assets/events"), query)
	if err != nil {
		return nil, err
	}

	var collection AssetEventCollection
	if err := json.Unmarshal(body, &collection); err != nil {
		return nil, fmt.Errorf("parsing asset events response: %w", err)
	}

	return collection.AssetEvents, nil
}
