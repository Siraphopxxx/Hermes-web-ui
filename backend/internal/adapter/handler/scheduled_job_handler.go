package handler

import (
	"strconv"

	"github.com/gofiber/fiber/v2"

	"hermes-backend/internal/usecase"
	"hermes-backend/pkg/response"
)

type ScheduledJobHandler struct {
	useCase *usecase.ScheduledJobUseCase
}

func NewScheduledJobHandler(useCase *usecase.ScheduledJobUseCase) *ScheduledJobHandler {
	return &ScheduledJobHandler{useCase: useCase}
}

func noCache(c *fiber.Ctx) {
	c.Set("Cache-Control", "no-store, no-cache, must-revalidate, proxy-revalidate")
	c.Set("Pragma", "no-cache")
	c.Set("Expires", "0")
}

func (h *ScheduledJobHandler) Create(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	var req usecase.ScheduledJobInput
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid scheduled job JSON body")
	}
	job, err := h.useCase.Create(c.UserContext(), req)
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.SuccessWithStatus(c, fiber.StatusCreated, job)
}

func (h *ScheduledJobHandler) List(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	jobs, err := h.useCase.List(c.UserContext())
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve scheduled jobs")
	}
	return response.Success(c, jobs)
}

func (h *ScheduledJobHandler) Get(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	job, err := h.useCase.Get(c.UserContext(), c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusNotFound, "Scheduled job not found")
	}
	return response.Success(c, job)
}

func (h *ScheduledJobHandler) Update(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	var req usecase.ScheduledJobUpdateInput
	if err := c.BodyParser(&req); err != nil {
		return response.Error(c, fiber.StatusBadRequest, "Invalid scheduled job JSON body")
	}
	job, err := h.useCase.Update(c.UserContext(), c.Params("id"), req)
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, job)
}

func (h *ScheduledJobHandler) Delete(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	if err := h.useCase.Delete(c.UserContext(), c.Params("id")); err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.Success(c, fiber.Map{"deleted": true})
}

func (h *ScheduledJobHandler) RunNow(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	run, err := h.useCase.RunNow(c.UserContext(), c.Params("id"))
	if err != nil {
		return response.Error(c, fiber.StatusBadRequest, err.Error())
	}
	return response.SuccessWithStatus(c, fiber.StatusAccepted, run)
}

func (h *ScheduledJobHandler) ListRuns(c *fiber.Ctx) error {
	noCache(c)
	if h.useCase == nil {
		return response.Error(c, fiber.StatusServiceUnavailable, "scheduled jobs are not configured")
	}
	limit, _ := strconv.Atoi(c.Query("limit", "20"))
	runs, err := h.useCase.ListRuns(c.UserContext(), c.Params("id"), limit)
	if err != nil {
		return response.Error(c, fiber.StatusInternalServerError, "Failed to retrieve scheduled job runs")
	}
	return response.Success(c, runs)
}
