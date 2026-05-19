package repository

import (
	"hermes-backend/internal/domain/entity"

	"gorm.io/gorm"
)

// SQLiteAgentRepository implements AgentRepository using GORM + SQLite.
type SQLiteAgentRepository struct {
	db *gorm.DB
}

// NewSQLiteAgentRepository creates a new SQLiteAgentRepository.
func NewSQLiteAgentRepository(db *gorm.DB) *SQLiteAgentRepository {
	return &SQLiteAgentRepository{db: db}
}

func (r *SQLiteAgentRepository) CreateAgent(agent *entity.Agent) error {
	return r.db.Create(agent).Error
}

func (r *SQLiteAgentRepository) GetAgents() ([]entity.Agent, error) {
	var agents []entity.Agent
	err := r.db.Order("created_at DESC").Find(&agents).Error
	return agents, err
}

func (r *SQLiteAgentRepository) GetAgentByID(id string) (*entity.Agent, error) {
	var agent entity.Agent
	err := r.db.First(&agent, "id = ?", id).Error
	if err != nil {
		return nil, err
	}
	return &agent, nil
}

func (r *SQLiteAgentRepository) GetAgentByName(name string) (*entity.Agent, error) {
	var agent entity.Agent
	err := r.db.First(&agent, "name = ?", name).Error
	if err != nil {
		return nil, err
	}
	return &agent, nil
}

func (r *SQLiteAgentRepository) UpdateAgent(agent *entity.Agent) error {
	return r.db.Save(agent).Error
}

func (r *SQLiteAgentRepository) DeleteAgent(id string) error {
	return r.db.Delete(&entity.Agent{}, "id = ?", id).Error
}
