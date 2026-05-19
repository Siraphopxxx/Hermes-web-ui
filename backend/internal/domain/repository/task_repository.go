package repository

import "hermes-backend/internal/domain/entity"

// TaskRepository defines persistence for orchestration timeline entries.
type TaskRepository interface {
	CreateTask(task *entity.Task) error
	GetTasksByConversationID(conversationID string) ([]entity.Task, error)
	DeleteTasksByConversationAndRootCallID(conversationID string, rootCallID string) error
}
