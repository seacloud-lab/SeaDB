package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
)

type ResponseWriter struct {
	w    http.ResponseWriter
	code int
}

func newReponseWriter(w http.ResponseWriter) *ResponseWriter {
	return &ResponseWriter{w: w}
}

func (w *ResponseWriter) Header() http.Header {
	return w.w.Header()
}

func (w *ResponseWriter) Write(data []byte) (int, error) {
	return w.w.Write(data)
}

func (w *ResponseWriter) WriteHeader(code int) {
	w.w.WriteHeader(code)
	w.code = code
}

func (w *ResponseWriter) StatusCode() int {
	if w.code == 0 {
		return http.StatusOK
	}
	return w.code
}

func parseJSON[T any](r *http.Request) (T, *appError) {
	var req T
	data, err := io.ReadAll(r.Body)
	if err != nil {
		return req, &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   err,
		}
	}
	r.Body = io.NopCloser(bytes.NewReader(data))
	if len(data) == 0 {
		return req, nil
	}
	decoder := json.NewDecoder(bytes.NewBuffer(data))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(&req)
	if err != nil {
		return req, &appError{
			Code:    http.StatusBadRequest,
			Message: fmt.Sprintf("failed to parse request: %v", err.Error()),
		}
	}
	return req, nil
}

func writeJSON(w http.ResponseWriter, rsp any) *appError {
	data, err := json.Marshal(rsp)
	if err != nil {
		return &appError{
			Code:    http.StatusInternalServerError,
			Message: "internal server error",
			Error:   fmt.Errorf("failed to marshal http response: %w", err),
		}
	}
	w.Write(data)
	return nil
}
