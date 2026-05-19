package repository

import "hermes-backend/internal/domain/entity"

// AgentRepository defines the interface for agent data access.
type AgentRepository interface {
	CreateAgent(agent *entity.Agent) error
	GetAgents() ([]entity.Agent, error)
	GetAgentByID(id string) (*entity.Agent, error)
	GetAgentByName(name string) (*entity.Agent, error)
	UpdateAgent(agent *entity.Agent) error
	DeleteAgent(id string) error
}
