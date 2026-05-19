package repository

import "hermes-backend/internal/domain/entity"

type ConversationRepository interface {
	CreateConversation(conv *entity.Conversation) error
	GetConversations() ([]entity.Conversation, error)
	GetConversationsByAgentID(agentID string) ([]entity.Conversation, error)
	GetConversationByID(id string) (*entity.Conversation, error)
	UpdateConversationTitle(id string, title string) (*entity.Conversation, error)
	DeleteConversation(id string) error

	CreateMessage(msg *entity.Message) error
	GetMessagesByConversationID(conversationID string) ([]entity.Message, error)
}
