package usecase

import (
	"strings"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/domain/repository"
)

type ConversationUseCase struct {
	repo repository.ConversationRepository
}

func NewConversationUseCase(repo repository.ConversationRepository) *ConversationUseCase {
	return &ConversationUseCase{repo: repo}
}

func (uc *ConversationUseCase) GetConversations() ([]entity.Conversation, error) {
	return uc.repo.GetConversations()
}

func (uc *ConversationUseCase) GetConversationsByAgent(agentID string) ([]entity.Conversation, error) {
	return uc.repo.GetConversationsByAgentID(agentID)
}

func (uc *ConversationUseCase) GetConversation(id string) (*entity.Conversation, error) {
	return uc.repo.GetConversationByID(id)
}

func (uc *ConversationUseCase) UpdateConversationTitle(id string, title string) (*entity.Conversation, error) {
	title = strings.TrimSpace(title)
	if title == "" {
		title = "Untitled Chat"
	}
	if len([]rune(title)) > 120 {
		title = string([]rune(title)[:120])
	}
	return uc.repo.UpdateConversationTitle(id, title)
}

func (uc *ConversationUseCase) DeleteConversation(id string) error {
	return uc.repo.DeleteConversation(id)
}
