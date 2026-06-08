package repository

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	domainErrors "hermes-backend/internal/domain/errors"
	"hermes-backend/internal/domain/service"
)

const defaultHermesRequestTimeout = 15 * time.Minute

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
		baseURL:    baseURL,
		apiKey:     apiKey,
		model:      model,
		httpClient: &http.Client{},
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

func (r *HermesRepository) responsesRequest(messages []map[string]string, stream bool) responsesRequest {
	instructions := "You are a helpful AI assistant. Answer accurately and clearly."
	if stream {
		instructions = "You are a helpful AI assistant."
	}
	return responsesRequest{
		Model:        r.model,
		Input:        buildInputMessages(messages),
		Instructions: instructions,
		Stream:       stream,
	}
}

func (r *HermesRepository) responsesEndpoint() string {
	return strings.TrimRight(r.baseURL, "/") + "/v1/responses"
}

// DebugRequest returns the redacted HTTP request that will be sent to Hermes.
func (r *HermesRepository) DebugRequest(messages []map[string]string, stream bool) any {
	headers := map[string]string{
		"Content-Type": "application/json",
	}
	if stream {
		headers["Accept"] = "text/event-stream"
	}
	if r.apiKey != "" {
		headers["Authorization"] = "Bearer ***"
	}
	return map[string]any{
		"method":  "POST",
		"url":     r.responsesEndpoint(),
		"headers": headers,
		"body":    r.responsesRequest(messages, stream),
	}
}

// SendMessage sends a non-streaming chat request to Hermes and returns the full response.
func (r *HermesRepository) SendMessage(messages []map[string]string) (string, error) {
	return r.SendMessageContext(context.Background(), messages)
}

// SendMessageContext sends a non-streaming chat request to Hermes and returns the full response.
func (r *HermesRepository) SendMessageContext(ctx context.Context, messages []map[string]string) (string, error) {
	output, _, err := r.SendMessageContextTrace(ctx, messages)
	return output, err
}

// SendMessageContextTrace sends a non-streaming request and returns raw request/response trace data.
func (r *HermesRepository) SendMessageContextTrace(ctx context.Context, messages []map[string]string) (string, service.AITrace, error) {
	reqBody := r.responsesRequest(messages, false)
	trace := service.AITrace{
		Request: r.DebugRequest(messages, false),
	}
	requestCtx, cancel := hermesRequestContext(ctx)
	defer cancel()

	body, err := json.Marshal(reqBody)
	if err != nil {
		trace.Error = err.Error()
		return "", trace, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(requestCtx, "POST", r.responsesEndpoint(), bytes.NewReader(body))
	if err != nil {
		trace.Error = err.Error()
		return "", trace, fmt.Errorf("failed to create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	if r.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+r.apiKey)
	}

	startedAt := time.Now()
	resp, err := r.httpClient.Do(req)
	trace.DurationMS = time.Since(startedAt).Milliseconds()
	if err != nil {
		if requestCtx.Err() != nil {
			trace.Error = requestCtx.Err().Error()
			return "", trace, requestCtx.Err()
		}
		if timeoutError, ok := err.(interface{ Timeout() bool }); ok && timeoutError.Timeout() {
			trace.Error = context.DeadlineExceeded.Error()
			return "", trace, context.DeadlineExceeded
		}
		trace.Error = domainErrors.ErrAIServiceUnavailable.Error()
		return "", trace, domainErrors.ErrAIServiceUnavailable
	}
	defer resp.Body.Close()

	rawBody, readErr := io.ReadAll(resp.Body)
	trace.Response = map[string]any{
		"status_code": resp.StatusCode,
		"headers":     resp.Header,
		"raw_body":    string(rawBody),
	}
	if readErr != nil {
		trace.Error = readErr.Error()
		return "", trace, fmt.Errorf("failed to read response: %w", readErr)
	}

	if resp.StatusCode != http.StatusOK {
		err := fmt.Errorf("hermes returned status %d: %s", resp.StatusCode, string(rawBody))
		trace.Error = err.Error()
		return "", trace, err
	}

	var result responsesAPIResponse
	if err := json.Unmarshal(rawBody, &result); err != nil {
		trace.Error = err.Error()
		return "", trace, fmt.Errorf("failed to decode response: %w", err)
	}

	// Extract and concatenate every text block from output messages.
	if len(result.Output) == 0 {
		err := fmt.Errorf("no output in response")
		trace.Error = err.Error()
		return "", trace, err
	}
	var builder strings.Builder
	for _, output := range result.Output {
		if output.Type != "message" {
			continue
		}
		for _, content := range output.Content {
			if content.Text == "" {
				continue
			}
			if builder.Len() > 0 {
				builder.WriteString("\n")
			}
			builder.WriteString(content.Text)
		}
	}
	if strings.TrimSpace(builder.String()) != "" {
		extracted := builder.String()
		if response, ok := trace.Response.(map[string]any); ok {
			response["extracted_text"] = extracted
		}
		return extracted, trace, nil
	}

	err = fmt.Errorf("no text content in response")
	trace.Error = err.Error()
	return "", trace, err
}

func hermesRequestContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, defaultHermesRequestTimeout)
}

// StreamMessage sends a streaming chat request to Hermes and returns the raw SSE body reader.
func (r *HermesRepository) StreamMessage(messages []map[string]string) (io.ReadCloser, error) {
	return r.StreamMessageContext(context.Background(), messages)
}

// StreamMessageContext sends a streaming chat request to Hermes and returns the raw SSE body reader.
func (r *HermesRepository) StreamMessageContext(ctx context.Context, messages []map[string]string) (io.ReadCloser, error) {
	reqBody := r.responsesRequest(messages, true)

	body, err := json.Marshal(reqBody)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, "POST", r.responsesEndpoint(), bytes.NewReader(body))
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
