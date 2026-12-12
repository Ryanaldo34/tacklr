package telemetry

import (
	"context"
	"errors"

	"go.opentelemetry.io/otel/attribute"
)

// ProviderStatus is HTTP metadata a provider error may carry. A model span
// reads it with errors.As when the request fails.
type ProviderStatus interface {
	error
	ProviderHTTPStatus() int
	ProviderErrorCode() string
}

// ClassedError is an error that names its class, for the error.type of
// the span or log that records it.
type ClassedError interface {
	error
	ErrorClass() string
}

// ErrorType is err's error.type: a cancelled or timed-out context, the
// class err names (ClassedError), or other.
func ErrorType(err error) string {
	classed, ok := errors.AsType[ClassedError](err)
	switch {
	case errors.Is(err, context.Canceled):
		return ErrorClassCancelled
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorClassTimeout
	case ok:
		return classed.ErrorClass()
	}
	return ErrorClassOther
}

// Identity is the static attributes every span of a session carries: its
// conversation id and its agent, when it has them.
func Identity(session, agent string) []attribute.KeyValue {
	var attrs []attribute.KeyValue
	if session != "" {
		attrs = append(attrs, attribute.String(AttrGenAIConversationID, session))
	}
	if agent != "" {
		attrs = append(attrs, attribute.String(AttrGenAIAgentName, agent))
	}
	return attrs
}
