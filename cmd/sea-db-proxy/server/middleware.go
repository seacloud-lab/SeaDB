package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/seafileltd/sea-db/cmd/sea-db-proxy/logger"

	log "github.com/sirupsen/logrus"
)

var (
	// ErrByClient is a special type of error, which is cause by client and
	// will not be logged.
	ErrByClient = errors.New("client error")
)

type APIContext struct {
	r *http.Request

	user string

	internal struct {
		w      http.ResponseWriter
		hijack bool

		code int
		res  any
		msg  string
	}
}

func newAPIContext(w http.ResponseWriter, r *http.Request) *APIContext {
	ctx := new(APIContext)
	ctx.r = r
	ctx.internal.w = w
	return ctx
}

func (ctx *APIContext) ResponseWriter() http.ResponseWriter {
	ctx.internal.hijack = true
	return newReponseWriter(ctx)
}

func (ctx *APIContext) SetStatus(code int) {
	ctx.internal.code = code
}

func (ctx *APIContext) SetResponse(res any) {
	ctx.internal.res = res
}

func (ctx *APIContext) SetError(code int, msg string) {
	ctx.internal.code = code
	ctx.internal.msg = msg
}

func (ctx *APIContext) flushResponse() {
	if ctx.internal.hijack {
		return
	}

	if ctx.internal.code == 0 {
		ctx.internal.code = http.StatusOK
	}

	ctx.internal.w.Header().Set("Content-Type", "application/json; charset=utf-8")
	ctx.internal.w.Header().Set("X-Content-Type-Options", "nosniff")
	ctx.internal.w.WriteHeader(ctx.internal.code)

	var res any
	if ctx.internal.code/100 == 2 {
		res = ctx.internal.res
	} else if ctx.internal.msg != "" {
		res = struct {
			Error string `json:"error"`
		}{ctx.internal.msg}
	}

	if res == nil {
		return
	}

	data, err := json.Marshal(res)
	if err != nil {
		log.Error(fmt.Errorf("failed to marshal response to json: %w", err))
		return
	}
	ctx.internal.w.Write(data)
}

type APIHandler[T any] struct {
	api func(*APIContext, T) error
}

func (handler APIHandler[T]) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx := newAPIContext(w, r)
	defer ctx.flushResponse()

	err := handler.handle(ctx)
	if err != nil && !errors.Is(err, ErrByClient) {
		log.Error(err)
	}
}

func (handler APIHandler[T]) handle(ctx *APIContext) error {
	defer outputLog(ctx, time.Now())

	var req T
	err := parseParameters(ctx, &req)
	if err != nil {
		return err
	}

	return handler.api(ctx, req)
}

func outputLog(ctx *APIContext, start time.Time) {
	if err := recover(); err != nil {
		log.Error(fmt.Sprintf("panic: %v\n%s", err, debug.Stack()))
		ctx.SetError(http.StatusInternalServerError, "internal server error")
	}

	baseID := ctx.r.PathValue("base_id")
	during := float64(time.Since(start).Milliseconds()) / 1000
	httpCode := ctx.internal.code
	if httpCode == 0 {
		httpCode = http.StatusOK
	}

	logger.AccessLog.Printf(
		"%q %q %q %d %.3f",
		ctx.r.Method,
		ctx.r.URL.RequestURI(),
		baseID,
		httpCode,
		during,
	)
}

type SkipParsingRequest any

func parseParameters(ctx *APIContext, req any) error {
	if _, ok := req.(SkipParsingRequest); ok {
		return nil
	}

	data, err := io.ReadAll(ctx.r.Body)
	if err != nil {
		ctx.SetError(http.StatusInternalServerError, "internal server error")
		return err
	}
	ctx.r.Body = io.NopCloser(bytes.NewReader(data))
	if len(data) == 0 {
		return nil
	}
	decoder := json.NewDecoder(bytes.NewBuffer(data))
	decoder.DisallowUnknownFields()
	err = decoder.Decode(req)
	if err != nil {
		ctx.SetError(http.StatusBadRequest, err.Error())
		return ErrByClient
	}
	return nil
}
