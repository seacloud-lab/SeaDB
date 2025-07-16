package utils

import (
	"context"
	"time"
)

type ReqInfo struct {
	Id       string
	Start    time.Time
	Uid      string
	DTableID string
	Info     string
	Cancel   context.CancelFunc
}

// set ctxKey type for context with value method
type ctxKey struct{}

// ReqIDKey
// set request id key with the type of ctxKey
var ReqIDKey ctxKey

func GetUserIdFromContext(ctx context.Context) string {
	value := ctx.Value(ReqIDKey)
	if value == nil {
		return ""
	}

	reqInfo, ok := value.(*ReqInfo)
	if !ok {
		return ""
	}

	return reqInfo.Uid
}
