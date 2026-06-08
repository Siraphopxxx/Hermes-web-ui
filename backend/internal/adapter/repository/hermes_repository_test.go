package repository

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestHermesDebugRequestRedactsAPIKeyAndNormalizesURL(t *testing.T) {
	repo := NewHermesRepository("http://example.test/", "secret-key", "model-x")

	raw := repo.DebugRequest([]map[string]string{{"role": "user", "content": "hello"}}, false)
	request, ok := raw.(map[string]any)
	if !ok {
		t.Fatalf("DebugRequest returned %T, want map[string]any", raw)
	}

	if got := request["url"]; got != "http://example.test/v1/responses" {
		t.Fatalf("url = %v, want normalized endpoint", got)
	}

	headers, ok := request["headers"].(map[string]string)
	if !ok {
		t.Fatalf("headers = %T, want map[string]string", request["headers"])
	}
	if got := headers["Authorization"]; got != "Bearer ***" {
		t.Fatalf("Authorization = %q, want redacted bearer", got)
	}

	data, err := json.Marshal(request)
	if err != nil {
		t.Fatalf("marshal debug request: %v", err)
	}
	if strings.Contains(string(data), "secret-key") {
		t.Fatalf("debug request leaked API key: %s", string(data))
	}
}

func TestHermesRepositoryUsesCallerDeadlineInsteadOfStaticHTTPTimeout(t *testing.T) {
	repo := NewHermesRepository("http://example.test/", "secret-key", "model-x")
	if repo.httpClient.Timeout != 0 {
		t.Fatalf("http client timeout = %s, want caller context to control request deadline", repo.httpClient.Timeout)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	requestCtx, requestCancel := hermesRequestContext(ctx)
	defer requestCancel()

	deadline, ok := requestCtx.Deadline()
	if !ok {
		t.Fatal("request context lost caller deadline")
	}
	parentDeadline, _ := ctx.Deadline()
	if !deadline.Equal(parentDeadline) {
		t.Fatalf("deadline = %s, want caller deadline %s", deadline, parentDeadline)
	}
}

func TestHermesSendMessageContextTraceExtractsAllTextBlocks(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.URL.Path; got != "/v1/responses" {
			t.Fatalf("path = %q, want /v1/responses", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer secret-key" {
			t.Fatalf("Authorization = %q, want real key on wire", got)
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{
			"id": "resp_test",
			"status": "completed",
			"output": [
				{
					"type": "message",
					"role": "assistant",
					"content": [
						{"type": "output_text", "text": "first"},
						{"type": "output_text", "text": "second"}
					]
				},
				{
					"type": "message",
					"role": "assistant",
					"content": [
						{"type": "output_text", "text": "third"}
					]
				}
			]
		}`))
	}))
	defer server.Close()

	repo := NewHermesRepository(server.URL+"/", "secret-key", "model-x")
	output, trace, err := repo.SendMessageContextTrace(context.Background(), []map[string]string{{"role": "user", "content": "hello"}})
	if err != nil {
		t.Fatalf("SendMessageContextTrace returned error: %v", err)
	}
	if output != "first\nsecond\nthird" {
		t.Fatalf("output = %q, want all text blocks", output)
	}

	response, ok := trace.Response.(map[string]any)
	if !ok {
		t.Fatalf("trace response = %T, want map[string]any", trace.Response)
	}
	if got := response["status_code"]; got != http.StatusOK {
		t.Fatalf("status_code = %v, want 200", got)
	}
	if got := response["extracted_text"]; got != output {
		t.Fatalf("extracted_text = %q, want %q", got, output)
	}
}
