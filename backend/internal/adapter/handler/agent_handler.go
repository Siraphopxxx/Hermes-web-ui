package handler

import (
	"log/slog"
	"strings"

	"github.com/gofiber/fiber/v2"

	"hermes-backend/internal/adapter/handler/dto"
	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

// AgentHandler handles HTTP requests for agent management.
type AgentHandler struct {
	agentUseCase *usecase.AgentUseCase
}

// NewAgentHandler creates a new AgentHandler.
func NewAgentHandler(agentUseCase *usecase.AgentUseCase) *AgentHandler {
	return &AgentHandler{
		agentUseCase: agentUseCase,
	}
}

// CreateAgent handles POST /api/agents
// @Summary      Register a new Hermes Agent
// @Description  Adds a new remote Hermes Agent instance to the registry.
// @Tags         Agents
// @Accept       json
// @Produce      json
// @Param        request body dto.CreateAgentRequest true "Agent details"
// @Success      201 {object} response.APIResponse{data=dto.AgentResponse}
// @Failure      400 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/agents [post]
func (h *AgentHandler) CreateAgent(c *fiber.Ctx) error {
	var req dto.CreateAgentRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid request body")
	}

	if req.Name == "" || req.URL == "" {
		return response.Error(c, fiber.StatusBadRequest, "Name and URL are required")
	}

	// Set defaults
	if req.Model == "" {
		req.Model = "hermes-agent"
	}
	if req.Role == "" {
		req.Role = "general"
	}

	agent, err := h.agentUseCase.CreateAgent(
		req.Name, req.URL, req.APIKey, req.Model, req.Role, req.Description,
		req.Capabilities, req.AllowedAgentIDs, req.DelegationPolicy,
		req.MaxDepth, req.MaxChildCalls, req.MaxParallelCalls, req.TimeoutSeconds,
		req.MaxCallsPerMinute, req.MaxCallsPerDay, req.MaxTokensPerDay,
		req.IsHub,
	)
	if err != nil {
		slog.Error("Failed to create agent", "error", err)
		return response.Error(c, fiber.StatusInternalServerError, "Failed to create agent")
	}

	return response.SuccessWithStatus(c, fiber.StatusCreated, toAgentResponse(agent))
}

// GetAgents handles GET /api/agents
// @Summary      List all registered agents
// @Description  Returns all Hermes Agent instances in the registry.
// @Tags         Agents
// @Produce      json
// @Success      200 {object} response.APIResponse{data=[]dto.AgentResponse}
// @Router       /api/agents [get]
func (h *AgentHandler) GetAgents(c *fiber.Ctx) error {
	agents, err := h.agentUseCase.GetAgents()
	if err != nil {
		slog.Error("Failed to get agents", "error", err)
		return response.Error(c, fiber.StatusInternalServerError, "Failed to get agents")
	}

	var res []dto.AgentResponse
	for _, a := range agents {
		res = append(res, *toAgentResponse(&a))
	}

	return response.Success(c, res)
}

// GetAgent handles GET /api/agents/:id
// @Summary      Get a single agent
// @Description  Returns details of a specific Hermes Agent by ID.
// @Tags         Agents
// @Produce      json
// @Param        id path string true "Agent ID"
// @Success      200 {object} response.APIResponse{data=dto.AgentResponse}
// @Failure      404 {object} response.APIResponse
// @Router       /api/agents/{id} [get]
func (h *AgentHandler) GetAgent(c *fiber.Ctx) error {
	id := c.Params("id")

	agent, err := h.agentUseCase.GetAgentByID(id)
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Agent not found")
	}

	return response.Success(c, toAgentResponse(agent))
}

// UpdateAgent handles PUT /api/agents/:id
// @Summary      Update an agent
// @Description  Updates details of an existing Hermes Agent.
// @Tags         Agents
// @Accept       json
// @Produce      json
// @Param        id path string true "Agent ID"
// @Param        request body dto.UpdateAgentRequest true "Updated agent details"
// @Success      200 {object} response.APIResponse{data=dto.AgentResponse}
// @Failure      400 {object} response.APIResponse
// @Failure      404 {object} response.APIResponse
// @Router       /api/agents/{id} [put]
func (h *AgentHandler) UpdateAgent(c *fiber.Ctx) error {
	id := c.Params("id")

	var req dto.UpdateAgentRequest
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid request body")
	}

	if req.Name == "" || req.URL == "" {
		return response.Error(c, fiber.StatusBadRequest, "Name and URL are required")
	}

	agent, err := h.agentUseCase.UpdateAgent(
		id, req.Name, req.URL, req.APIKey, req.Model, req.Role, req.Description,
		req.Capabilities, req.AllowedAgentIDs, req.DelegationPolicy,
		req.MaxDepth, req.MaxChildCalls, req.MaxParallelCalls, req.TimeoutSeconds,
		req.MaxCallsPerMinute, req.MaxCallsPerDay, req.MaxTokensPerDay,
		req.IsHub,
	)
	if err != nil {
		slog.Error("Failed to update agent", "error", err)
		return response.Error(c, fiber.StatusNotFound, "Agent not found")
	}

	return response.Success(c, toAgentResponse(agent))
}

// DeleteAgent handles DELETE /api/agents/:id
// @Summary      Delete an agent
// @Description  Removes a Hermes Agent from the registry.
// @Tags         Agents
// @Param        id path string true "Agent ID"
// @Success      200 {object} response.APIResponse
// @Failure      500 {object} response.APIResponse
// @Router       /api/agents/{id} [delete]
func (h *AgentHandler) DeleteAgent(c *fiber.Ctx) error {
	id := c.Params("id")

	if err := h.agentUseCase.DeleteAgent(id); err != nil {
		slog.Error("Failed to delete agent", "error", err)
		return response.Error(c, fiber.StatusInternalServerError, "Failed to delete agent")
	}

	return response.Success(c, nil)
}

// CheckHealth handles POST /api/agents/:id/health
// @Summary      Check agent health
// @Description  Pings the agent's /v1/models endpoint to verify it's online.
// @Tags         Agents
// @Param        id path string true "Agent ID"
// @Success      200 {object} response.APIResponse{data=dto.HealthResponse}
// @Failure      404 {object} response.APIResponse
// @Router       /api/agents/{id}/health [post]
func (h *AgentHandler) CheckHealth(c *fiber.Ctx) error {
	id := c.Params("id")

	status, err := h.agentUseCase.CheckAgentHealth(id)
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Agent not found")
	}

	return response.Success(c, dto.HealthResponse{
		AgentID: id,
		Status:  status,
	})
}

// toAgentResponse converts an entity.Agent to a dto.AgentResponse (hiding sensitive fields).
func toAgentResponse(agent *entity.Agent) *dto.AgentResponse {
	return &dto.AgentResponse{
		ID:                agent.ID,
		Name:              agent.Name,
		URL:               agent.URL,
		Model:             agent.Model,
		Role:              agent.Role,
		Description:       agent.Description,
		Capabilities:      agent.Capabilities,
		AllowedAgentIDs:   agent.AllowedAgentIDs,
		DelegationPolicy:  defaultAgentDelegationPolicy(agent.DelegationPolicy),
		MaxDepth:          agent.MaxDepth,
		MaxChildCalls:     agent.MaxChildCalls,
		MaxParallelCalls:  agent.MaxParallelCalls,
		TimeoutSeconds:    agent.TimeoutSeconds,
		MaxCallsPerMinute: agent.MaxCallsPerMinute,
		MaxCallsPerDay:    agent.MaxCallsPerDay,
		MaxTokensPerDay:   agent.MaxTokensPerDay,
		IsHub:             agent.IsHub,
		HasAPIKey:         agent.APIKey != "",
		Status:            agent.Status,
		CreatedAt:         agent.CreatedAt.Format("2006-01-02T15:04:05Z"),
		UpdatedAt:         agent.UpdatedAt.Format("2006-01-02T15:04:05Z"),
	}
}

func defaultAgentDelegationPolicy(policy string) string {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "disabled":
		return "disabled"
	case "always":
		return "always"
	}
	return "auto"
}
