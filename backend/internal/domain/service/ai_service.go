package service

import (
	"context"
	"io"
)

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
