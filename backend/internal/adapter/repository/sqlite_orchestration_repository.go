package repository

import (
	"fmt"
	"time"

	"hermes-backend/internal/domain/entity"
	domainRepository "hermes-backend/internal/domain/repository"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// SQLiteOrchestrationRepository stores durable orchestration state in SQLite.
type SQLiteOrchestrationRepository struct {
	db *gorm.DB
}

func NewSQLiteOrchestrationRepository(db *gorm.DB) domainRepository.OrchestrationRepository {
	return &SQLiteOrchestrationRepository{db: db}
}

func (r *SQLiteOrchestrationRepository) CreateJob(job *entity.OrchestrationJob) error {
	return r.db.Create(job).Error
}

func (r *SQLiteOrchestrationRepository) UpdateJob(job *entity.OrchestrationJob) error {
	job.UpdatedAt = time.Now()
	return r.db.Save(job).Error
}

func (r *SQLiteOrchestrationRepository) UpdateJobIfStatus(job *entity.OrchestrationJob, statuses ...string) (bool, error) {
	if len(statuses) == 0 {
		return false, nil
	}
	job.UpdatedAt = time.Now()
	result := r.db.Model(&entity.OrchestrationJob{}).
		Where("id = ? AND status IN ?", job.ID, statuses).
		Updates(jobUpdateValues(job))
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

func (r *SQLiteOrchestrationRepository) CompleteJobWithMessage(job *entity.OrchestrationJob, message *entity.Message) (bool, error) {
	if job == nil {
		return false, nil
	}
	job.UpdatedAt = time.Now()
	returnValue := false
	err := r.db.Transaction(func(tx *gorm.DB) error {
		result := tx.Model(&entity.OrchestrationJob{}).
			Where("id = ? AND status = ?", job.ID, "running").
			Updates(jobUpdateValues(job))
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
		returnValue = true
		if message != nil {
			if err := tx.Create(message).Error; err != nil {
				return err
			}
			if err := tx.Model(&entity.Conversation{}).
				Where("id = ?", message.ConversationID).
				Update("updated_at", message.CreatedAt).Error; err != nil {
				return err
			}
		}
		return nil
	})
	return returnValue, err
}

func (r *SQLiteOrchestrationRepository) ClaimQueuedJob(id string) (*entity.OrchestrationJob, bool, error) {
	now := time.Now()
	result := r.db.Model(&entity.OrchestrationJob{}).
		Where("id = ? AND status = ?", id, "queued").
		Updates(map[string]any{
			"status":       "running",
			"attempts":     gorm.Expr("attempts + ?", 1),
			"started_at":   now,
			"completed_at": nil,
			"updated_at":   now,
		})
	if result.Error != nil {
		return nil, false, result.Error
	}
	if result.RowsAffected == 0 {
		job, err := r.GetJobByID(id)
		if err != nil {
			return nil, false, err
		}
		return job, false, nil
	}

	job, err := r.GetJobByID(id)
	return job, true, err
}

func jobUpdateValues(job *entity.OrchestrationJob) map[string]any {
	return map[string]any{
		"conversation_id": job.ConversationID,
		"agent_id":        job.AgentID,
		"mode":            job.Mode,
		"status":          job.Status,
		"attempts":        job.Attempts,
		"max_attempts":    job.MaxAttempts,
		"request_json":    job.RequestJSON,
		"result":          job.Result,
		"last_error":      job.LastError,
		"started_at":      job.StartedAt,
		"completed_at":    job.CompletedAt,
		"created_at":      job.CreatedAt,
		"updated_at":      job.UpdatedAt,
	}
}

func (r *SQLiteOrchestrationRepository) GetJobByID(id string) (*entity.OrchestrationJob, error) {
	var job entity.OrchestrationJob
	if err := r.db.First(&job, "id = ?", id).Error; err != nil {
		return nil, err
	}
	return &job, nil
}

func (r *SQLiteOrchestrationRepository) GetJobsByConversationID(conversationID string) ([]entity.OrchestrationJob, error) {
	var jobs []entity.OrchestrationJob
	err := r.db.
		Where("conversation_id = ?", conversationID).
		Order("created_at ASC").
		Find(&jobs).Error
	return jobs, err
}

func (r *SQLiteOrchestrationRepository) ListJobsByStatus(statuses ...string) ([]entity.OrchestrationJob, error) {
	var jobs []entity.OrchestrationJob
	if len(statuses) == 0 {
		return jobs, nil
	}
	err := r.db.
		Where("status IN ?", statuses).
		Order("created_at ASC").
		Find(&jobs).Error
	return jobs, err
}

func (r *SQLiteOrchestrationRepository) ListRecentJobs(limit int) ([]entity.OrchestrationJob, error) {
	if limit <= 0 {
		limit = 20
	}
	var jobs []entity.OrchestrationJob
	err := r.db.
		Order("created_at DESC").
		Limit(limit).
		Find(&jobs).Error
	return jobs, err
}

func (r *SQLiteOrchestrationRepository) CountJobsByStatus() (map[string]int64, error) {
	type row struct {
		Status string
		Count  int64
	}
	var rows []row
	if err := r.db.Model(&entity.OrchestrationJob{}).
		Select("status, count(*) as count").
		Group("status").
		Scan(&rows).Error; err != nil {
		return nil, err
	}

	counts := make(map[string]int64, len(rows))
	for _, item := range rows {
		counts[item.Status] = item.Count
	}
	return counts, nil
}

func (r *SQLiteOrchestrationRepository) ReserveAgentUsage(agentID string, estimatedInputTokens int, limits domainRepository.AgentQuotaLimit) error {
	if agentID == "" {
		return nil
	}
	now := time.Now().UTC()
	day := now.Format("2006-01-02")
	minuteWindow := now.Format("200601021504")
	id := agentID + ":" + day

	return r.db.Transaction(func(tx *gorm.DB) error {
		seed := entity.AgentUsage{
			ID:           id,
			AgentID:      agentID,
			Day:          day,
			MinuteWindow: minuteWindow,
			CreatedAt:    now,
			UpdatedAt:    now,
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&seed).Error; err != nil {
			return err
		}

		if err := tx.Model(&entity.AgentUsage{}).
			Where("id = ? AND minute_window <> ?", id, minuteWindow).
			Updates(map[string]any{
				"minute_window": minuteWindow,
				"calls_minute":  0,
				"updated_at":    now,
			}).Error; err != nil {
			return err
		}

		query := tx.Model(&entity.AgentUsage{}).Where("id = ?", id)
		if limits.MaxCallsPerMinute > 0 {
			query = query.Where("calls_minute + ? <= ?", 1, limits.MaxCallsPerMinute)
		}
		if limits.MaxCallsPerDay > 0 {
			query = query.Where("calls_day + ? <= ?", 1, limits.MaxCallsPerDay)
		}
		if limits.MaxTokensPerDay > 0 {
			query = query.Where("input_tokens_day + output_tokens_day + ? <= ?", estimatedInputTokens, limits.MaxTokensPerDay)
		}

		result := query.Updates(map[string]any{
			"calls_minute":     gorm.Expr("calls_minute + ?", 1),
			"calls_day":        gorm.Expr("calls_day + ?", 1),
			"input_tokens_day": gorm.Expr("input_tokens_day + ?", estimatedInputTokens),
			"updated_at":       now,
		})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected > 0 {
			return nil
		}

		var usage entity.AgentUsage
		if err := tx.Where("id = ?", id).Limit(1).Find(&usage).Error; err != nil {
			return err
		}
		if limits.MaxCallsPerMinute > 0 && usage.CallsMinute+1 > limits.MaxCallsPerMinute {
			return fmt.Errorf("agent rate limit exceeded: %d calls/minute", limits.MaxCallsPerMinute)
		}
		if limits.MaxCallsPerDay > 0 && usage.CallsDay+1 > limits.MaxCallsPerDay {
			return fmt.Errorf("agent daily call limit exceeded: %d calls/day", limits.MaxCallsPerDay)
		}
		return fmt.Errorf("agent daily token limit exceeded: %d tokens/day", limits.MaxTokensPerDay)
	})
}

func (r *SQLiteOrchestrationRepository) AddAgentOutputUsage(agentID string, outputTokens int) error {
	if agentID == "" || outputTokens <= 0 {
		return nil
	}
	now := time.Now().UTC()
	day := now.Format("2006-01-02")
	id := agentID + ":" + day
	return r.db.Model(&entity.AgentUsage{}).
		Where("id = ?", id).
		Updates(map[string]any{
			"output_tokens_day": gorm.Expr("output_tokens_day + ?", outputTokens),
			"updated_at":        now,
		}).Error
}

func (r *SQLiteOrchestrationRepository) ListAgentUsageByDay(day string) ([]entity.AgentUsage, error) {
	var usage []entity.AgentUsage
	err := r.db.
		Where("day = ?", day).
		Order("calls_day DESC, updated_at DESC").
		Find(&usage).Error
	return usage, err
}
