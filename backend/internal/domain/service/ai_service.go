package service

import (
	"context"
	"io"
)

// AITrace contains HTTP-level request/response data for monitor inspection.
type AITrace struct {
	Request    any    `json:"request,omitempty"`
	Response   any    `json:"response,omitempty"`
	Error      string `json:"error,omitempty"`
	DurationMS int64  `json:"duration_ms,omitempty"`
}

// AIService defines the interface for communicating with an AI provider.
type AIService interface {
	// SendMessage sends a message and returns the full response.
	SendMessage(messages []map[string]string) (string, error)

	// SendMessageContext sends a message and can be cancelled by the caller.
	SendMessageContext(ctx context.Context, messages []map[string]string) (string, error)

	// StreamMessage sends a message and returns a reader for streaming response chunks.
	StreamMessage(messages []map[string]string) (io.ReadCloser, error)

	// StreamMessageContext streams a message and can be cancelled by the caller.
	StreamMessageContext(ctx context.Context, messages []map[string]string) (io.ReadCloser, error)
}

// RequestDebuggableAIService can expose the exact HTTP request shape it will send.
type RequestDebuggableAIService interface {
	DebugRequest(messages []map[string]string, stream bool) any
}

// TraceableAIService can return extracted output plus raw provider trace data.
type TraceableAIService interface {
	SendMessageContextTrace(ctx context.Context, messages []map[string]string) (string, AITrace, error)
}
