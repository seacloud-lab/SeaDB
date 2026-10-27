package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/seafileltd/sea-db/utils"
	log "github.com/sirupsen/logrus"
)

type ClientError struct {
	StatusCode  int
	Body        []byte
	ContentType string
}

func (e *ClientError) Error() string {
	return string(e.Body)
}

var (
	baseNameCache     = utils.NewCache[string](10 * time.Minute)
	resolveBaseClient = &http.Client{Timeout: 5 * time.Second}
)

func resolveBaseRequest(r *http.Request) (*http.Request, *appError) {
	baseRef := mux.Vars(r)["base_id"]
	if baseRef == "" || uuid.Validate(baseRef) == nil {
		return r, nil
	}

	load := func() (string, error) {
		return fetchBaseID(r, baseRef)
	}

	var baseID string
	var err error

	if baseRef == "template" {
		baseID, err = load()
	} else {
		baseID, err = baseNameCache.Load(r.Context(), baseRef, load)
	}
	if err != nil {
		var clientErr *ClientError
		if errors.As(err, &clientErr) {
			return nil, &appError{Code: clientErr.StatusCode, Error: clientErr}
		}
		return nil, &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to resolve base name: %w", err),
		}
	}

	req := r.Clone(r.Context())
	parts := strings.SplitN(req.URL.Path, "/", 5)
	if len(parts) != 5 || parts[3] != baseRef {
		return nil, &appError{
			Code:    http.StatusBadRequest,
			Message: "invalid base path",
		}
	}
	parts[3] = baseID
	req.URL.Path = strings.Join(parts, "/")
	req.URL.RawPath = ""
	vars := make(map[string]string, len(mux.Vars(r)))
	for key, value := range mux.Vars(r) {
		vars[key] = value
	}
	vars["base_id"] = baseID

	return mux.SetURLVars(req, vars), nil
}

func fetchBaseID(r *http.Request, baseRef string) (string, error) {
	members.mutex.Lock()
	urls := make([]string, 0, len(members.urls))
	for _, nodeURL := range members.urls {
		urls = append(urls, nodeURL)
	}
	members.mutex.Unlock()

	if len(urls) == 0 {
		return "", fmt.Errorf("no SeaDB server available")
	}

	rand.Shuffle(len(urls), func(i, j int) {
		urls[i], urls[j] = urls[j], urls[i]
	})

	var lastErr error
	for _, nodeURL := range urls {
		status, baseID, err := fetchBaseIDFromServer(r, nodeURL, baseRef)
		if err == nil {
			return baseID, nil
		}
		if status >= 400 && status < 500 {
			return "", err
		}
		lastErr = err
	}

	return "", lastErr
}

func fetchBaseIDFromServer(r *http.Request, nodeURL, baseRef string) (int, string, error) {
	endpoint := strings.TrimRight(nodeURL, "/") + "/api/v1/resolve-base?name=" + url.QueryEscape(baseRef)
	req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, endpoint, nil)
	if err != nil {
		return -1, "", err
	}

	req.Header.Set("Authorization", r.Header.Get("Authorization"))
	rsp, err := resolveBaseClient.Do(req)
	if err != nil {
		return -1, "", err
	}
	defer rsp.Body.Close()

	if rsp.StatusCode != http.StatusOK {
		data, _ := io.ReadAll(io.LimitReader(rsp.Body, 4096))
		if rsp.StatusCode >= 400 && rsp.StatusCode < 500 {
			return rsp.StatusCode, "", &ClientError{
				StatusCode:  rsp.StatusCode,
				Body:        data,
				ContentType: rsp.Header.Get("Content-Type"),
			}
		}
		return rsp.StatusCode, "", fmt.Errorf("%s", string(data))
	}

	var result struct {
		BaseID string `json:"base_id"`
	}
	if err := json.NewDecoder(io.LimitReader(rsp.Body, 4096)).Decode(&result); err != nil {
		return rsp.StatusCode, "", err
	}
	if err := uuid.Validate(result.BaseID); err != nil {
		return rsp.StatusCode, "", fmt.Errorf("invalid resolved base id: %w", err)
	}

	return rsp.StatusCode, result.BaseID, nil
}

func updateBaseAPI(w http.ResponseWriter, r *http.Request) *appError {
	defer baseNameCache.Clear()

	response := newReponseWriter(w)
	if err := memberWriteAPI(response, r); err != nil {
		return err
	}

	if response.StatusCode()/100 == 2 {
		clearBaseNameCache(r.Header.Get("Authorization"))
	}
	return nil
}

// Clear the base name and base ID caches on all nodes after updating the base name and base ID.
func clearBaseNameCache(authorization string) {
	members.mutex.Lock()
	urls := make(map[int]string, len(members.urls))
	for id, nodeURL := range members.urls {
		urls[id] = nodeURL
	}
	members.mutex.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	for id, nodeURL := range urls {
		wg.Add(1)
		go func() {
			defer wg.Done()
			err := clearBaseNameCacheForServer(ctx, nodeURL, authorization)
			if err != nil {
				log.Errorf("failed to clear base name cache on node %d: %v", id, err)
			}
		}()
	}
	wg.Wait()
}

func clearBaseNameCacheForServer(ctx context.Context, nodeURL, authorization string) error {
	r, err := http.NewRequestWithContext(ctx, http.MethodDelete, strings.TrimRight(nodeURL, "/")+"/api/v1/base-name-cache", nil)
	if err != nil {
		return err
	}

	r.Header.Set("Authorization", authorization)
	rsp, err := resolveBaseClient.Do(r)
	if err != nil {
		return err
	}
	defer rsp.Body.Close()

	if rsp.StatusCode != http.StatusOK {
		return fmt.Errorf("clear base name cache return status: %d", rsp.StatusCode)
	}

	return nil
}
