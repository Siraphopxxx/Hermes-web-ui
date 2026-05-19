package handler

import (
	"github.com/gofiber/fiber/v2"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

type ConversationHandler struct {
	useCase *usecase.ConversationUseCase
}

type updateConversationTitleRequest struct {
	Title string `json:"title"`
}

func NewConversationHandler(useCase *usecase.ConversationUseCase) *ConversationHandler {
	return &ConversationHandler{useCase: useCase}
}

// GetConversations handles GET /api/conversations
// @Summary      Get all conversations
// @Description  Retrieves a list of all chat conversations.
// @Tags         Conversations
// @Produce      json
// @Success      200 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/conversations [get]
func (h *ConversationHandler) GetConversations(c *fiber.Ctx) error {
	agentID := c.Query("agent_id")
	var convs []entity.Conversation
	var err error

	if agentID != "" {
		convs, err = h.useCase.GetConversationsByAgent(agentID)
	} else {
		convs, err = h.useCase.GetConversations()
	}

	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve conversations")
	}
	return response.Success(c, convs)
}

// GetConversation handles GET /api/conversations/:id
// @Summary      Get conversation by ID
// @Description  Retrieves a specific conversation and its messages.
// @Tags         Conversations
// @Produce      json
// @Param        id path string true "Conversation ID"
// @Success      200 {object} response.APIResponse
// @Failure      404 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/conversations/{id} [get]
func (h *ConversationHandler) GetConversation(c *fiber.Ctx) error {
	id := c.Params("id")
	conv, err := h.useCase.GetConversation(id)
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Conversation not found")
	}
	return response.Success(c, conv)
}

// UpdateConversationTitle handles PATCH /api/conversations/:id
func (h *ConversationHandler) UpdateConversationTitle(c *fiber.Ctx) error {
	id := c.Params("id")
	var req updateConversationTitleRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid request body")
	}
	conv, err := h.useCase.UpdateConversationTitle(id, req.Title)
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Conversation not found")
	}
	return response.Success(c, conv)
}

// DeleteConversation handles DELETE /api/conversations/:id
// @Summary      Delete conversation by ID
// @Description  Deletes a specific conversation and its messages.
// @Tags         Conversations
// @Produce      json
// @Param        id path string true "Conversation ID"
// @Success      200 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/conversations/{id} [delete]
func (h *ConversationHandler) DeleteConversation(c *fiber.Ctx) error {
	id := c.Params("id")
	if err := h.useCase.DeleteConversation(id); err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to delete conversation")
	}
	return response.Success(c, fiber.Map{"deleted": true})
}
