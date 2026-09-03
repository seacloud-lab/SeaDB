package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Client sends requests to one SeaDB server and retains the current API key.
type Client struct {
	KeyID   string
	Encoded string

	server string
	http   *http.Client
}

// Error describes a non-success response from SeaDB.
type Error struct {
	StatusCode int
	Message    string
}

func (e *Error) Error() string {
	if e.Message != "" {
		return e.Message
	}
	return fmt.Sprintf("SeaDB API returned HTTP %d", e.StatusCode)
}

type pingResponse struct {
	Result string `json:"ret"`
}

type errorResponse struct {
	Message string `json:"error_message"`
}

// NormalizeServer validates and canonicalizes a SeaDB server URL.
func NormalizeServer(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", errors.New("server URL is required")
	}

	parsed, err := url.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("invalid server URL: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", errors.New("server URL scheme must be http or https")
	}
	if parsed.Host == "" {
		return "", errors.New("server URL must include a host")
	}
	if parsed.User != nil {
		return "", errors.New("server URL must not include user information")
	}
	if parsed.RawQuery != "" || parsed.Fragment != "" {
		return "", errors.New("server URL must not include a query or fragment")
	}

	parsed.Path = strings.TrimRight(parsed.Path, "/")
	return parsed.String(), nil
}

// NewClient validates the endpoint and creates a client with a per-command timeout.
func NewClient(server string, timeout time.Duration) (*Client, error) {
	server, err := NormalizeServer(server)
	if err != nil {
		return nil, err
	}
	if timeout <= 0 {
		return nil, errors.New("HTTP timeout must be greater than zero")
	}
	return &Client{
		server: server,
		http:   &http.Client{Timeout: timeout},
	}, nil
}

// NewClientWithoutTimeout validates the endpoint and creates a client without a global HTTP timeout.
func NewClientWithoutTimeout(server string) (*Client, error) {
	server, err := NormalizeServer(server)
	if err != nil {
		return nil, err
	}
	return &Client{
		server: server,
		http:   &http.Client{},
	}, nil
}

// Ping verifies that the target endpoint is a responsive SeaDB server.
func (c *Client) Ping(ctx context.Context) error {
	response := pingResponse{}
	if err := c.DoJSON(ctx, http.MethodGet, "/ping", "", nil, &response); err != nil {
		return fmt.Errorf("ping SeaDB server: %w", err)
	}
	if response.Result != "pong" {
		return fmt.Errorf("ping SeaDB server: unexpected response %q", response.Result)
	}
	return nil
}

// DoJSON sends one JSON request and decodes the success response into
// responseBody, which callers may leave nil to discard it.
func (c *Client) DoJSON(
	ctx context.Context,
	method string,
	path string,
	authorization string,
	requestBody any,
	responseBody any,
) error {
	var body io.Reader
	if requestBody != nil {
		encoded, err := json.Marshal(requestBody)
		if err != nil {
			return fmt.Errorf("encode request: %w", err)
		}
		body = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, c.server+path, body)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	if requestBody != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	if authorization != "" {
		request.Header.Set("Authorization", authorization)
	}

	response, err := c.http.Do(request)
	if err != nil {
		return fmt.Errorf("send request: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return decodeError(response)
	}
	if responseBody == nil {
		return nil
	}
	if err := json.NewDecoder(response.Body).Decode(responseBody); err != nil {
		return fmt.Errorf("decode response: %w", err)
	}
	return nil
}

// IsInvalidAPIKey reports whether SeaDB rejected the current API key as unusable.
func IsInvalidAPIKey(err error) bool {
	var apiErr *Error
	return errors.As(err, &apiErr) && apiErr.Message == "invalid api key"
}

func apiKeyAuthorization(encoded string) string {
	return "ApiKey " + encoded
}

func decodeError(response *http.Response) error {
	data, err := io.ReadAll(response.Body)
	if err != nil {
		return fmt.Errorf("read error response: %w", err)
	}

	payload := errorResponse{}
	if err := json.Unmarshal(data, &payload); err != nil || payload.Message == "" {
		payload.Message = strings.TrimSpace(string(data))
	}
	if payload.Message == "" {
		payload.Message = response.Status
	}
	return &Error{
		StatusCode: response.StatusCode,
		Message:    payload.Message,
	}
}
