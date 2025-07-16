package utils

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// HttpReqContext provides a context for all outgoing HTTP requests.
// HttpReqCancel can be used to cancel all outgoing HTTP requests when the
// server needs to be shut down.
var HttpReqContext, HttpReqCancel = context.WithCancel(context.Background())

func GetAuthorizationToken(h http.Header) string {
	auth := h.Get("Authorization")
	splitResult := strings.Split(auth, " ")
	if len(splitResult) > 1 {
		return splitResult[1]
	}
	return ""
}
func GetAuthorizationTokenFromQuery(v url.Values) string {
	auth := v.Get("authorization")
	splitResult := strings.Split(auth, " ")
	if len(splitResult) > 1 {
		return splitResult[1]
	}
	return ""
}

func HttpCommon(method, url string, header map[string][]string, reader io.Reader) (int, []byte, error) {
	ctx, cancel := context.WithTimeout(HttpReqContext, 5*time.Minute)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, method, url, reader)
	if err != nil {
		return -1, nil, err
	}
	req.Header = header

	rsp, err := http.DefaultClient.Do(req)
	if err != nil {
		return -1, nil, err
	}
	defer rsp.Body.Close()

	if rsp.StatusCode == http.StatusNotFound {
		return rsp.StatusCode, nil, fmt.Errorf("url %s not found", url)
	}
	body, err := io.ReadAll(rsp.Body)
	if err != nil {
		return rsp.StatusCode, nil, err
	}

	return rsp.StatusCode, body, nil
}
