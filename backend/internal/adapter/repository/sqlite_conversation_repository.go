package repository

import (
	"time"

	"hermes-backend/internal/domain/entity"
	domainRepository "hermes-backend/internal/domain/repository"

	"gorm.io/gorm"
)

type SQLiteConversationRepository struct {
	db *gorm.DB
}

// NewSQLiteConversationRepository creates a new instance of SQLiteConversationRepository.
func NewSQLiteConversationRepository(db *gorm.DB) domainRepository.ConversationRepository {
	return &SQLiteConversationRepository{db: db}
}

func (r *SQLiteConversationRepository) CreateConversation(conv *entity.Conversation) error {
	return r.db.Create(conv).Error
}

func (r *SQLiteConversationRepository) GetConversations() ([]entity.Conversation, error) {
	var convs []entity.Conversation
	err := r.db.Order("updated_at DESC").Find(&convs).Error
	return convs, err
}

func (r *SQLiteConversationRepository) GetConversationsByAgentID(agentID string) ([]entity.Conversation, error) {
	var convs []entity.Conversation
	err := r.db.Where("agent_id = ?", agentID).Order("updated_at DESC").Find(&convs).Error
	return convs, err
}

func (r *SQLiteConversationRepository) GetConversationByID(id string) (*entity.Conversation, error) {
	var conv entity.Conversation
	err := r.db.
		Preload("Messages", func(db *gorm.DB) *gorm.DB {
			return db.Order("created_at ASC")
		}).
		Preload("Tasks", func(db *gorm.DB) *gorm.DB {
			return db.Order("created_at ASC, round ASC")
		}).
		First(&conv, "id = ?", id).Error
	if err != nil {
		return nil, err
	}
	return &conv, nil
}

func (r *SQLiteConversationRepository) UpdateConversationTitle(id string, title string) (*entity.Conversation, error) {
	if err := r.db.Model(&entity.Conversation{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"title":      title,
			"updated_at": time.Now(),
		}).Error; err != nil {
		return nil, err
	}
	return r.GetConversationByID(id)
}

func (r *SQLiteConversationRepository) DeleteConversation(id string) error {
	return r.db.Delete(&entity.Conversation{}, "id = ?", id).Error
}

func (r *SQLiteConversationRepository) CreateMessage(msg *entity.Message) error {
	// Also update the conversation's updated_at timestamp
	err := r.db.Create(msg).Error
	if err == nil {
		r.db.Model(&entity.Conversation{}).Where("id = ?", msg.ConversationID).Update("updated_at", msg.CreatedAt)
	}
	return err
}

func (r *SQLiteConversationRepository) GetMessagesByConversationID(conversationID string) ([]entity.Message, error) {
	var messages []entity.Message
	err := r.db.Where("conversation_id = ?", conversationID).Order("created_at ASC").Find(&messages).Error
	return messages, err
}
