package api

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

const ndjsonContentType = "application/x-ndjson"

type ImportResult struct {
	BaseID       string `json:"base_id"`
	TemplateName string `json:"template_name"`
}

// ExportBase streams the JSONL export of one base into writer. The writer is
// written incrementally so large bases are never buffered in memory.
func (c *Client) ExportBase(ctx context.Context, baseID string, writer io.Writer) error {
	path := fmt.Sprintf("/api/v1/%s/export", url.PathEscape(baseID))
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, c.server+path, nil)
	if err != nil {
		return fmt.Errorf("failed to create export request: %w", err)
	}
	request.Header.Set("Accept", ndjsonContentType)
	request.Header.Set("Authorization", apiKeyAuthorization(c.Encoded))

	response, err := c.http.Do(request)
	if err != nil {
		return fmt.Errorf("failed to send export request: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return decodeError(response)
	}
	if _, err := io.Copy(writer, response.Body); err != nil {
		return fmt.Errorf("failed to read export base: %w", err)
	}
	return nil
}

// ImportBase streams a JSONL import body from reader to SeaDB and returns the
// id of the newly created base. The reader is read incrementally so the
// dump is never buffered in memory.
func (c *Client) ImportBase(ctx context.Context, reader io.Reader) (ImportResult, error) {
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.server+"/api/v1/import", reader)
	if err != nil {
		return ImportResult{}, fmt.Errorf("failed to create import request: %w", err)
	}
	request.Header.Set("Content-Type", ndjsonContentType)
	request.Header.Set("Authorization", apiKeyAuthorization(c.Encoded))

	response, err := c.http.Do(request)
	if err != nil {
		return ImportResult{}, fmt.Errorf("failed to send import request: %w", err)
	}
	defer response.Body.Close()

	if response.StatusCode < http.StatusOK || response.StatusCode >= http.StatusMultipleChoices {
		return ImportResult{}, decodeError(response)
	}

	var result ImportResult
	if err := json.NewDecoder(response.Body).Decode(&result); err != nil {
		return ImportResult{}, fmt.Errorf("failed to decode response: %w", err)
	}
	if result.BaseID == "" {
		return ImportResult{}, fmt.Errorf("failed to decode response: missing base_id")
	}
	return result, nil
}
