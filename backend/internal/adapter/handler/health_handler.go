package handler

import (
	"github.com/gofiber/fiber/v2"

	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

// HealthHandler handles HTTP requests for health checks.
type HealthHandler struct {
	healthUseCase *usecase.HealthUseCase
}

// NewHealthHandler creates a new HealthHandler.
func NewHealthHandler(healthUseCase *usecase.HealthUseCase) *HealthHandler {
	return &HealthHandler{
		healthUseCase: healthUseCase,
	}
}

// Check handles GET /api/health — basic health check.
// @Summary      Health check
// @Description  Returns the health status of the API server.
// @Tags         Health
// @Produce      json
// @Success      200 {object} response.APIResponse
// @Router       /api/health [get]
func (h *HealthHandler) Check(c *fiber.Ctx) error {
	return response.Success(c, fiber.Map{
		"status":  "ok",
		"service": "hermes-web-ui-api",
	})
}

// CheckHermes handles GET /api/health/hermes — checks Hermes Agent connectivity.
// @Summary      Hermes Agent health check
// @Description  Checks if the Hermes AI Agent gateway is reachable and responding.
// @Tags         Health
// @Produce      json
// @Success      200 {object} response.APIResponse
// @Failure      503 {object} response.APIResponse
// @Router       /api/health/hermes [get]
func (h *HealthHandler) CheckHermes(c *fiber.Ctx) error {
	healthy, err := h.healthUseCase.CheckHermesHealth()
	if err != nil || !healthy {
		return response.Error(c, fiber.StatusServiceUnavailable, "Hermes Agent is not reachable")
	}

	return response.Success(c, fiber.Map{
		"status":  "ok",
		"service": "hermes-agent",
	})
}
