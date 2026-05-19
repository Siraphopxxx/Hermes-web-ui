package repository

import (
	"hermes-backend/internal/domain/entity"
	domainRepository "hermes-backend/internal/domain/repository"

	"gorm.io/gorm"
)

// SQLiteTaskRepository stores orchestration timeline entries in SQLite.
type SQLiteTaskRepository struct {
	db *gorm.DB
}

func NewSQLiteTaskRepository(db *gorm.DB) domainRepository.TaskRepository {
	return &SQLiteTaskRepository{db: db}
}

func (r *SQLiteTaskRepository) CreateTask(task *entity.Task) error {
	return r.db.Create(task).Error
}

func (r *SQLiteTaskRepository) GetTasksByConversationID(conversationID string) ([]entity.Task, error) {
	var tasks []entity.Task
	err := r.db.
		Where("conversation_id = ?", conversationID).
		Order("created_at ASC, round ASC").
		Find(&tasks).Error
	return tasks, err
}

func (r *SQLiteTaskRepository) DeleteTasksByConversationAndRootCallID(conversationID string, rootCallID string) error {
	if conversationID == "" || rootCallID == "" {
		return nil
	}

	tasks, err := r.GetTasksByConversationID(conversationID)
	if err != nil {
		return err
	}

	callIDs := map[string]bool{rootCallID: true}
	taskIDs := map[string]bool{}
	changed := true
	for changed {
		changed = false
		for _, task := range tasks {
			if taskIDs[task.ID] {
				continue
			}
			if callIDs[task.CallID] || callIDs[task.ParentCallID] {
				taskIDs[task.ID] = true
				if task.CallID != "" && !callIDs[task.CallID] {
					callIDs[task.CallID] = true
					changed = true
				}
			}
		}
	}

	if len(taskIDs) == 0 {
		return nil
	}
	ids := make([]string, 0, len(taskIDs))
	for id := range taskIDs {
		ids = append(ids, id)
	}
	return r.db.Delete(&entity.Task{}, "id IN ?", ids).Error
}
