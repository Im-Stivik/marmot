package qliksense

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const providerName = "Qlik Sense"

// Item represents a Qlik Cloud item from the Items REST API.
type Item struct {
	ID              string     `json:"id"`
	Name            string     `json:"name"`
	Description     string     `json:"description"`
	OwnerID         string     `json:"ownerId"`
	SpaceID         string     `json:"spaceId"`
	ResourceID      string     `json:"resourceId"`
	ResourceType    string     `json:"resourceType"`
	ResourceUpdated string     `json:"resourceUpdatedAt"`
	ReloadStatus    string     `json:"resourceReloadStatus"`
	Links           ItemLinks  `json:"links"`
	Meta            ItemMeta   `json:"meta"`
}

type ItemLinks struct {
	Open struct {
		Href string `json:"href"`
	} `json:"open"`
}

type ItemMeta struct {
	Tags []struct {
		Name string `json:"name"`
	} `json:"tags"`
}

type itemsResponse struct {
	Data  []Item `json:"data"`
	Links struct {
		Next struct {
			Href string `json:"href"`
		} `json:"next"`
	} `json:"links"`
}

// EnterpriseApp represents an app from the QRS hub list API.
type EnterpriseApp struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	Published bool   `json:"published"`
	Stream    *struct {
		Name string `json:"name"`
	} `json:"stream"`
	PublishTime string `json:"publishTime"`
}

// EnterpriseSheet represents a sheet object from the QRS API.
type EnterpriseSheet struct {
	ID             string `json:"id"`
	Name           string `json:"name"`
	ObjectType     string `json:"objectType"`
	EngineObjectID string `json:"engineObjectId"`
	Published      bool   `json:"published"`
	App            *struct {
		ID string `json:"id"`
	} `json:"app"`
}

// ClientConfig holds configuration for the Qlik API client.
type ClientConfig struct {
	BaseURL        string
	Deployment     string
	APIKey         string
	UserDirectory  string
	UserID         string
	VirtualProxy   string
	Timeout        time.Duration
}

// Client is a Qlik Sense REST API client.
type Client struct {
	baseURL       string
	deployment    string
	apiKey        string
	userDirectory string
	userID        string
	virtualProxy  string
	httpClient    *http.Client
}

// NewClient creates a new Qlik Sense API client.
func NewClient(config ClientConfig) *Client {
	timeout := config.Timeout
	if timeout == 0 {
		timeout = 60 * time.Second
	}

	return &Client{
		baseURL:       strings.TrimSuffix(config.BaseURL, "/"),
		deployment:    config.Deployment,
		apiKey:        config.APIKey,
		userDirectory: config.UserDirectory,
		userID:        config.UserID,
		virtualProxy:  strings.Trim(config.VirtualProxy, "/"),
		httpClient: &http.Client{
			Timeout: timeout,
		},
	}
}

func (c *Client) isCloud() bool {
	return c.deployment != "enterprise"
}

func (c *Client) qrsPath(path string) string {
	if c.virtualProxy != "" {
		return fmt.Sprintf("/%s/qrs%s", c.virtualProxy, path)
	}
	return "/qrs" + path
}

func (c *Client) randomXrfKey() string {
	const chars = "abcdefghijklmnop"
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "abcdefghijklmnop"
	}
	for i := range b {
		b[i] = chars[int(b[i])%len(chars)]
	}
	return string(b)
}

func (c *Client) doRequest(ctx context.Context, method, path string, query url.Values) ([]byte, error) {
	reqURL := c.baseURL + path
	if len(query) > 0 {
		reqURL = fmt.Sprintf("%s?%s", reqURL, query.Encode())
	}

	req, err := http.NewRequestWithContext(ctx, method, reqURL, nil)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}

	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	if !c.isCloud() && c.userDirectory != "" && c.userID != "" {
		req.Header.Set("X-Qlik-User", fmt.Sprintf("UserDirectory=%s;UserId=%s", c.userDirectory, c.userID))
	}

	req.Header.Set("Accept", "application/json")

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
		return nil, fmt.Errorf("API error (status %d): %s", resp.StatusCode, string(body))
	}

	return body, nil
}

func (c *Client) doRequestURL(ctx context.Context, method, fullURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, fullURL, nil)
	if err != nil {
		return nil, fmt.Errorf("creating request: %w", err)
	}

	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	req.Header.Set("Accept", "application/json")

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
		return nil, fmt.Errorf("API error (status %d): %s", resp.StatusCode, string(body))
	}

	return body, nil
}

// ListCloudApps returns analytics apps from Qlik Cloud via the Items API.
func (c *Client) ListCloudApps(ctx context.Context) ([]Item, error) {
	var allItems []Item
	nextURL := ""

	for {
		var body []byte
		var err error

		if nextURL != "" {
			body, err = c.doRequestURL(ctx, http.MethodGet, nextURL)
		} else {
			query := url.Values{}
			query.Set("resourceType", "app")
			query.Set("limit", "100")
			body, err = c.doRequest(ctx, http.MethodGet, "/api/v1/items", query)
		}
		if err != nil {
			return nil, err
		}

		var response itemsResponse
		if err := json.Unmarshal(body, &response); err != nil {
			return nil, fmt.Errorf("parsing items response: %w", err)
		}

		allItems = append(allItems, response.Data...)

		if response.Links.Next.Href == "" {
			break
		}
		nextURL = response.Links.Next.Href
	}

	return allItems, nil
}

// ListEnterpriseApps returns apps from Qlik Sense Enterprise via the QRS hub list API.
func (c *Client) ListEnterpriseApps(ctx context.Context) ([]EnterpriseApp, error) {
	query := url.Values{}
	query.Set("xrfkey", c.randomXrfKey())

	body, err := c.doRequest(ctx, http.MethodGet, c.qrsPath("/app/hublist/full"), query)
	if err != nil {
		return nil, err
	}

	var apps []EnterpriseApp
	if err := json.Unmarshal(body, &apps); err != nil {
		return nil, fmt.Errorf("parsing hub list response: %w", err)
	}

	return apps, nil
}

// ListEnterpriseSheets returns sheets for a specific app from the QRS API.
func (c *Client) ListEnterpriseSheets(ctx context.Context, appID string) ([]EnterpriseSheet, error) {
	query := url.Values{}
	query.Set("xrfkey", c.randomXrfKey())
	query.Set("filter", fmt.Sprintf("objectType eq 'sheet' and app.id eq %s", appID))

	body, err := c.doRequest(ctx, http.MethodGet, c.qrsPath("/app/object/full"), query)
	if err != nil {
		return nil, err
	}

	var sheets []EnterpriseSheet
	if err := json.Unmarshal(body, &sheets); err != nil {
		return nil, fmt.Errorf("parsing sheets response: %w", err)
	}

	return sheets, nil
}
