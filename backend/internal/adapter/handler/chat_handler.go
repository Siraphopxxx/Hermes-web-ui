package handler

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"

	"hermes-backend/internal/adapter/handler/dto"
	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

// ChatHandler handles HTTP requests for chat operations.
type ChatHandler struct {
	chatUseCase *usecase.ChatUseCase
}

// NewChatHandler creates a new ChatHandler.
func NewChatHandler(chatUseCase *usecase.ChatUseCase) *ChatHandler {
	return &ChatHandler{
		chatUseCase: chatUseCase,
	}
}

// SendMessage handles POST /api/chat — non-streaming chat.
// @Summary      Send a chat message (non-streaming)
// @Description  Sends a message to Hermes AI and returns the full response at once.
// @Tags         Chat
// @Accept       json
// @Produce      json
// @Param        request body dto.ChatRequest true "Chat request payload"
// @Success      200 {object} response.APIResponse{data=dto.ChatResponse}
// @Failure      400 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/chat [post]
func (h *ChatHandler) SendMessage(c *fiber.Ctx) error {
	var req dto.ChatRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid request body")
	}

	if req.Message == "" {
		return response.Error(c, fiber.StatusBadRequest, "Message is required")
	}

	messages := buildMessages(req)

	var reply string
	var err error
	if req.Orchestrate {
		reply, err = h.chatUseCase.OrchestrateMessageWithModeContext(c.UserContext(), "", req.AgentID, req.OrchestrationMode, messages, nil)
	} else {
		reply, err = h.chatUseCase.SendMessageContext(c.UserContext(), req.AgentID, messages)
	}
	if err != nil {
		slog.Error("Failed to send message", "error", err)
		return response.Error(c, fiber.StatusBadGateway, fmt.Sprintf("Failed to get AI response: %v", err))
	}

	return response.Success(c, dto.ChatResponse{Reply: reply})
}

func (h *ChatHandler) EnqueueMessage(c *fiber.Ctx) error {
	var req dto.ChatRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid request body")
	}
	if req.Message == "" {
		return response.Error(c, fiber.StatusBadRequest, "Message is required")
	}

	messages := buildMessages(req)
	conversationAgentID := req.AgentID
	if hubAgentID, err := h.chatUseCase.ResolveHubAgentID(req.AgentID); err == nil && hubAgentID != "" {
		conversationAgentID = hubAgentID
	}

	title := "New Conversation"
	runes := []rune(req.Message)
	if len(runes) > 30 {
		title = string(runes[:30]) + "..."
	} else if len(runes) > 0 {
		title = string(runes)
	}

	conversationID, err := h.chatUseCase.EnsureConversationForAgent(req.ConversationID, conversationAgentID, title)
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to initialize conversation")
	}
	if err := h.chatUseCase.SaveMessage(conversationID, "user", req.Message); err != nil {
		slog.Error("Failed to save queued user message", "error", err)
	}

	h.chatUseCase.StartOrchestrationWorkers(1)
	job, err := h.chatUseCase.EnqueueOrchestrationJob(conversationID, req.AgentID, req.OrchestrationMode, messages)
	if err != nil {
		slog.Error("Failed to enqueue orchestration job", "error", err)
		return response.Error(c, fiber.StatusInternalServerError, "Failed to enqueue orchestration job")
	}
	return response.SuccessWithStatus(c, fiber.StatusAccepted, fiber.Map{
		"job_id":          job.ID,
		"conversation_id": conversationID,
		"status":          job.Status,
		"job":             job,
	})
}

func (h *ChatHandler) GetJob(c *fiber.Ctx) error {
	job, err := h.chatUseCase.GetOrchestrationJob(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Job not found")
	}
	return response.Success(c, job)
}

func (h *ChatHandler) GetJobs(c *fiber.Ctx) error {
	conversationID := c.Query("conversation_id")
	if conversationID == "" {
		return response.Error(c, fiber.StatusBadRequest, "conversation_id is required")
	}
	jobs, err := h.chatUseCase.GetOrchestrationJobsByConversation(conversationID)
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve jobs")
	}
	return response.Success(c, jobs)
}

func (h *ChatHandler) RetryJob(c *fiber.Ctx) error {
	h.chatUseCase.StartOrchestrationWorkers(1)
	job, err := h.chatUseCase.RetryOrchestrationJob(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, job)
}

func (h *ChatHandler) CancelJob(c *fiber.Ctx) error {
	job, err := h.chatUseCase.CancelOrchestrationJob(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, job)
}

func (h *ChatHandler) PauseJob(c *fiber.Ctx) error {
	job, err := h.chatUseCase.PauseOrchestrationJob(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, job)
}

func (h *ChatHandler) ResumeJob(c *fiber.Ctx) error {
	h.chatUseCase.StartOrchestrationWorkers(1)
	job, err := h.chatUseCase.ResumeOrchestrationJob(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, job)
}

func (h *ChatHandler) GetMetrics(c *fiber.Ctx) error {
	metrics, err := h.chatUseCase.GetOrchestrationMetrics()
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve metrics")
	}
	return response.Success(c, metrics)
}

func (h *ChatHandler) GetReplay(c *fiber.Ctx) error {
	replay, err := h.chatUseCase.GetOrchestrationReplay(c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve replay")
	}
	return response.Success(c, replay)
}

// StreamMessage handles POST /api/chat/stream — SSE streaming chat.
// @Summary      Stream a chat message (SSE)
// @Description  Sends a message to Hermes AI and returns the response as a Server-Sent Events stream. Events include: response.output_text.delta (main text), response.reasoning.delta (thinking process), hermes.tool.progress (tool usage), and response.completed (stats).
// @Tags         Chat
// @Accept       json
// @Produce      text/event-stream
// @Param        request body dto.ChatRequest true "Chat request payload"
// @Success      200 {string} string "SSE event stream"
// @Failure      400 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/chat/stream [post]
func (h *ChatHandler) StreamMessage(c *fiber.Ctx) error {
	var req dto.ChatRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid request body")
	}

	if req.Message == "" {
		return response.Error(c, fiber.StatusBadRequest, "Message is required")
	}

	messages := buildMessages(req)

	conversationAgentID := req.AgentID
	if req.Orchestrate {
		if hubAgentID, err := h.chatUseCase.ResolveHubAgentID(req.AgentID); err == nil && hubAgentID != "" {
			conversationAgentID = hubAgentID
		}
	}

	// Ensure conversation exists
	title := "New Conversation"
	if req.Message != "" && len(req.Message) > 0 {
		runes := []rune(req.Message)
		if len(runes) > 30 {
			title = string(runes[:30]) + "..."
		} else {
			title = string(runes)
		}
	}
	conversationID, err := h.chatUseCase.EnsureConversationForAgent(req.ConversationID, conversationAgentID, title)
	if err != nil {
		slog.Error("Failed to ensure conversation", "error", err)
		return response.Error(c, fiber.StatusInternalServerError, "Failed to initialize conversation")
	}

	// Save user message
	if err := h.chatUseCase.SaveMessage(conversationID, "user", req.Message); err != nil {
		slog.Error("Failed to save user message", "error", err)
		// We can still proceed even if saving fails, but ideally we log it.
	}

	// Set SSE headers
	c.Set("Content-Type", "text/event-stream")
	c.Set("Cache-Control", "no-cache")
	c.Set("Connection", "keep-alive")
	c.Set("X-Accel-Buffering", "no")
	c.Set("Transfer-Encoding", "chunked")

	if req.Orchestrate {
		c.Context().SetBodyStreamWriter(fasthttp.StreamWriter(func(w *bufio.Writer) {
			_ = writeSSEJSON(w, "conversation.id", map[string]string{"id": conversationID, "agent_id": conversationAgentID})

			emit := func(eventType string, payload any) error {
				return writeSSEJSON(w, eventType, payload)
			}

			assistantContent, err := h.chatUseCase.OrchestrateMessageStreamWithModeContext(c.UserContext(), conversationID, req.AgentID, req.OrchestrationMode, messages, emit)
			if err != nil {
				slog.Error("Failed to orchestrate stream", "error", err)
				_ = writeSSEJSON(w, "hermes.tool.progress", map[string]string{
					"emoji": "⚠️",
					"label": "Orchestration failed: " + err.Error(),
				})
				assistantContent = "ไม่สามารถทำ orchestration ได้ กรุณาลองใหม่อีกครั้ง"
				streamTextDeltas(w, assistantContent)
				_ = writeSSEJSON(w, "response.completed", map[string]any{
					"response": map[string]any{
						"usage": map[string]int{
							"input_tokens":  0,
							"output_tokens": 0,
							"total_tokens":  0,
						},
					},
				})
			}

			if assistantContent != "" {
				if err := h.chatUseCase.SaveMessage(conversationID, "assistant", assistantContent); err != nil {
					slog.Error("Failed to save orchestrated assistant message", "error", err)
				}
			}
		}))

		return nil
	}

	// Get streaming reader from Hermes
	reader, err := h.chatUseCase.StreamMessageContext(c.UserContext(), req.AgentID, messages)
	if err != nil {
		slog.Error("Failed to start stream", "error", err)
		return response.Error(c, fiber.StatusBadGateway, fmt.Sprintf("Failed to start AI stream: %v", err))
	}

	// Stream response — reader is closed inside the callback
	c.Context().SetBodyStreamWriter(fasthttp.StreamWriter(func(w *bufio.Writer) {
		defer reader.Close()

		// Send the conversation ID as the very first event
		_ = writeSSEJSON(w, "conversation.id", map[string]string{"id": conversationID, "agent_id": conversationAgentID})

		scanner := bufio.NewScanner(reader)
		scanner.Buffer(make([]byte, 64*1024), 1024*1024)

		var assistantContent string
		var currentEventType string

		for scanner.Scan() {
			line := scanner.Text()
			fmt.Fprintf(w, "%s\n", line)

			// Simple SSE parsing to accumulate assistant's text
			if len(line) > 7 && line[:7] == "event: " {
				currentEventType = line[7:]
			} else if len(line) > 6 && line[:6] == "data: " && currentEventType == "response.output_text.delta" {
				dataStr := line[6:]
				var parsedData struct {
					Delta string `json:"delta"`
				}
				if err := json.Unmarshal([]byte(dataStr), &parsedData); err == nil {
					assistantContent += parsedData.Delta
				}
			}

			if err := w.Flush(); err != nil {
				slog.Error("Failed to flush stream", "error", err)
				return
			}
		}

		if err := scanner.Err(); err != nil {
			slog.Error("Scanner error during stream", "error", err)
		}

		if assistantContent != "" {
			if err := h.chatUseCase.SaveMessage(conversationID, "assistant", assistantContent); err != nil {
				slog.Error("Failed to save assistant message", "error", err)
			}
		}
	}))

	return nil
}

func writeSSEJSON(w *bufio.Writer, eventType string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", eventType, data); err != nil {
		return err
	}
	return w.Flush()
}

func streamTextDeltas(w *bufio.Writer, text string) {
	runes := []rune(text)
	const chunkSize = 18
	for start := 0; start < len(runes); start += chunkSize {
		end := start + chunkSize
		if end > len(runes) {
			end = len(runes)
		}
		if err := writeSSEJSON(w, "response.output_text.delta", map[string]string{
			"delta": string(runes[start:end]),
		}); err != nil {
			return
		}
	}
}

// buildMessages constructs the OpenAI-compatible messages array from the request.
func buildMessages(req dto.ChatRequest) []map[string]string {
	var messages []map[string]string

	if len(req.History) > 0 {
		messages = append(messages, req.History...)
	}

	messages = append(messages, map[string]string{
		"role":    "user",
		"content": req.Message,
	})

	return messages
}
