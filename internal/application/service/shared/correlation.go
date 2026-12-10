package shared

import (
	"context"
	"strings"
)

type correlationContextKey string

const correlationIDKey correlationContextKey = "correlation_id"

func WithCorrelationID(ctx context.Context, correlationID string) context.Context {
	correlationID = strings.TrimSpace(correlationID)
	if correlationID == "" {
		return ctx
	}
	return context.WithValue(ctx, correlationIDKey, correlationID)
}

func CorrelationIDFromContext(ctx context.Context) string {
	if v, ok := ctx.Value(correlationIDKey).(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}
