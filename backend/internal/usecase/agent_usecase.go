package usecase

import (
	"fmt"
	"net/http"
	"strings"
	"time"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/domain/repository"

	"github.com/google/uuid"
)

// AgentUseCase handles the business logic for agent management.
type AgentUseCase struct {
	agentRepo  repository.AgentRepository
	httpClient *http.Client
}

// NewAgentUseCase creates a new AgentUseCase.
func NewAgentUseCase(agentRepo repository.AgentRepository) *AgentUseCase {
	return &AgentUseCase{
		agentRepo: agentRepo,
		httpClient: &http.Client{
			Timeout: 10 * time.Second,
		},
	}
}

// CreateAgent registers a new Hermes Agent.
func (uc *AgentUseCase) CreateAgent(name, url, apiKey, model, role, description, capabilities, allowedAgentIDs, delegationPolicy string, maxDepth, maxChildCalls, maxParallelCalls, timeoutSeconds, maxCallsPerMinute, maxCallsPerDay, maxTokensPerDay int, isHub bool) (*entity.Agent, error) {
	agent := &entity.Agent{
		ID:                uuid.New().String(),
		Name:              name,
		URL:               url,
		APIKey:            apiKey,
		Model:             model,
		Role:              role,
		Description:       description,
		Capabilities:      capabilities,
		AllowedAgentIDs:   allowedAgentIDs,
		DelegationPolicy:  defaultDelegationPolicy(delegationPolicy),
		MaxDepth:          maxDepth,
		MaxChildCalls:     maxChildCalls,
		MaxParallelCalls:  maxParallelCalls,
		TimeoutSeconds:    timeoutSeconds,
		MaxCallsPerMinute: maxCallsPerMinute,
		MaxCallsPerDay:    maxCallsPerDay,
		MaxTokensPerDay:   maxTokensPerDay,
		IsHub:             isHub,
		Status:            "unknown",
		CreatedAt:         time.Now(),
		UpdatedAt:         time.Now(),
	}

	if err := uc.agentRepo.CreateAgent(agent); err != nil {
		return nil, fmt.Errorf("failed to create agent: %w", err)
	}

	return agent, nil
}

// GetAgents returns all registered agents.
func (uc *AgentUseCase) GetAgents() ([]entity.Agent, error) {
	return uc.agentRepo.GetAgents()
}

// GetAgentByID returns a single agent by ID.
func (uc *AgentUseCase) GetAgentByID(id string) (*entity.Agent, error) {
	return uc.agentRepo.GetAgentByID(id)
}

// UpdateAgent updates an existing agent.
func (uc *AgentUseCase) UpdateAgent(id, name, url, apiKey, model, role, description, capabilities, allowedAgentIDs, delegationPolicy string, maxDepth, maxChildCalls, maxParallelCalls, timeoutSeconds, maxCallsPerMinute, maxCallsPerDay, maxTokensPerDay int, isHub bool) (*entity.Agent, error) {
	agent, err := uc.agentRepo.GetAgentByID(id)
	if err != nil {
		return nil, fmt.Errorf("agent not found: %w", err)
	}

	agent.Name = name
	agent.URL = url
	if apiKey != "" {
		agent.APIKey = apiKey // Only update if provided (so user doesn't have to re-enter)
	}
	agent.Model = model
	agent.Role = role
	agent.Description = description
	agent.Capabilities = capabilities
	agent.AllowedAgentIDs = allowedAgentIDs
	agent.DelegationPolicy = defaultDelegationPolicy(delegationPolicy)
	agent.MaxDepth = maxDepth
	agent.MaxChildCalls = maxChildCalls
	agent.MaxParallelCalls = maxParallelCalls
	agent.TimeoutSeconds = timeoutSeconds
	agent.MaxCallsPerMinute = maxCallsPerMinute
	agent.MaxCallsPerDay = maxCallsPerDay
	agent.MaxTokensPerDay = maxTokensPerDay
	agent.IsHub = isHub
	agent.UpdatedAt = time.Now()

	if err := uc.agentRepo.UpdateAgent(agent); err != nil {
		return nil, fmt.Errorf("failed to update agent: %w", err)
	}

	return agent, nil
}

func defaultDelegationPolicy(policy string) string {
	switch strings.ToLower(strings.TrimSpace(policy)) {
	case "disabled":
		return "disabled"
	case "always":
		return "always"
	}
	return "auto"
}

// DeleteAgent removes an agent.
func (uc *AgentUseCase) DeleteAgent(id string) error {
	return uc.agentRepo.DeleteAgent(id)
}

// CheckAgentHealth pings the agent's /v1/models endpoint to check if it's online.
func (uc *AgentUseCase) CheckAgentHealth(id string) (string, error) {
	agent, err := uc.agentRepo.GetAgentByID(id)
	if err != nil {
		return "unknown", fmt.Errorf("agent not found: %w", err)
	}

	req, err := http.NewRequest("GET", agent.URL+"/v1/models", nil)
	if err != nil {
		return "offline", nil
	}

	if agent.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+agent.APIKey)
	}

	resp, err := uc.httpClient.Do(req)
	if err != nil {
		// Update status in DB
		agent.Status = "offline"
		agent.UpdatedAt = time.Now()
		uc.agentRepo.UpdateAgent(agent)
		return "offline", nil
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusOK {
		agent.Status = "online"
	} else {
		agent.Status = "offline"
	}

	agent.UpdatedAt = time.Now()
	uc.agentRepo.UpdateAgent(agent)

	return agent.Status, nil
}
