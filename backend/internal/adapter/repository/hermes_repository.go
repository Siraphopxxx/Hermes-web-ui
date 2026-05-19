package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	domainErrors "hermes-backend/internal/domain/errors"
)

// HermesRepository implements the AIService interface by communicating with the Hermes Agent API.
type HermesRepository struct {
	baseURL    string
	apiKey     string
	model      string
	httpClient *http.Client
}

// NewHermesRepository creates a new HermesRepository.
func NewHermesRepository(baseURL, apiKey, model string) *HermesRepository {
	return &HermesRepository{
		baseURL: baseURL,
		apiKey:  apiKey,
		model:   model,
		httpClient: &http.Client{
			Timeout: 120 * time.Second,
		},
	}
}

// inputMessage represents a single message in the input array.
type inputMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// responsesRequest represents the OpenAI-compatible Responses API format.
// Input is an array of messages for proper role separation.
type responsesRequest struct {
	Model        string         `json:"model"`
	Input        []inputMessage `json:"input"`
	Instructions string         `json:"instructions"`
	Stream       bool           `json:"stream"`
}

// responsesAPIResponse represents the Responses API response format.
type responsesAPIResponse struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Output []struct {
		Type    string `json:"type"`
		Role    string `json:"role"`
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
	} `json:"output"`
}

// buildInputMessages converts the messages map to a typed input array.
func buildInputMessages(messages []map[string]string) []inputMessage {
	input := make([]inputMessage, 0, len(messages))
	for _, msg := range messages {
		input = append(input, inputMessage{
			Role:    msg["role"],
			Content: msg["content"],
		})
	}
	return input
}

// SendMessage sends a non-streaming chat request to Hermes and returns the full response.
func (r *HermesRepository) SendMessage(messages []map[string]string) (string, error) {
	return r.SendMessageContext(context.Background(), messages)
}

// SendMessageContext sends a non-streaming chat request to Hermes and returns the full response.
func (r *HermesRepository) SendMessageContext(ctx context.Context, messages []map[string]string) (string, error) {
	reqBody := responsesRequest{
		Model:        r.model,
		Input:        buildInputMessages(messages),
		Instructions: "You are a helpful AI assistant. Answer accurately and clearly.",
		Stream:       false,
	}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", r.baseURL+"/v1/responses", bytes.NewReader(body))
	if err != nil {
		return "", fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		return "", domainErrors.ErrAIServiceUnavailable
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		return "", fmt.Errorf("hermes returned status %d: %s", resp.StatusCode, string(body))
	}

	var result responsesAPIResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("failed to decode response: %w", err)
	}

	// Extract text from the first output message
	if len(result.Output) == 0 {
		return "", fmt.Errorf("no output in response")
	}
	for _, output := range result.Output {
		if output.Type == "message" && len(output.Content) > 0 {
			return output.Content[0].Text, nil
		}
	}

	return "", fmt.Errorf("no text content in response")
}

// StreamMessage sends a streaming chat request to Hermes and returns the raw SSE body reader.
func (r *HermesRepository) StreamMessage(messages []map[string]string) (io.ReadCloser, error) {
	return r.StreamMessageContext(context.Background(), messages)
}

// StreamMessageContext sends a streaming chat request to Hermes and returns the raw SSE body reader.
func (r *HermesRepository) StreamMessageContext(ctx context.Context, messages []map[string]string) (io.ReadCloser, error) {
	reqBody := responsesRequest{
		Model:        r.model,
		Input:        buildInputMessages(messages),
		Instructions: "You are a helpful AI assistant.",
		Stream:       true,
	}

	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", r.baseURL+"/v1/responses", bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}

	// Use a client without timeout for streaming
	streamClient := &http.Client{}
	resp, err := streamClient.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, domainErrors.ErrAIServiceUnavailable
	}

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
		resp.Body.Close()
		return nil, fmt.Errorf("hermes returned status %d: %s", resp.StatusCode, string(body))
	}

	return resp.Body, nil
}
