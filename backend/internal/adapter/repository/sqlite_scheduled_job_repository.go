package repository

import (
	"time"

	"hermes-backend/internal/domain/entity"
	domainRepository "hermes-backend/internal/domain/repository"

	"gorm.io/gorm"
)

type SQLiteScheduledJobRepository struct {
	db *gorm.DB
}

func NewSQLiteScheduledJobRepository(db *gorm.DB) domainRepository.ScheduledJobRepository {
	return &SQLiteScheduledJobRepository{db: db}
}

func (r *SQLiteScheduledJobRepository) CreateJob(job *entity.ScheduledJob) error {
	return r.db.Create(job).Error
}

func (r *SQLiteScheduledJobRepository) UpdateJob(job *entity.ScheduledJob) error {
	job.UpdatedAt = time.Now()
	return r.db.Save(job).Error
}

func (r *SQLiteScheduledJobRepository) DeleteJob(id string) error {
	return r.db.Delete(&entity.ScheduledJob{}, "id = ?", id).Error
}

func (r *SQLiteScheduledJobRepository) GetJob(id string) (*entity.ScheduledJob, error) {
	var job entity.ScheduledJob
	if err := r.db.First(&job, "id = ?", id).Error; err != nil {
		return nil, err
	}
	return &job, nil
}

func (r *SQLiteScheduledJobRepository) ListJobs() ([]entity.ScheduledJob, error) {
	var jobs []entity.ScheduledJob
	err := r.db.Order("created_at DESC").Find(&jobs).Error
	return jobs, err
}

func (r *SQLiteScheduledJobRepository) ListDueJobs(now time.Time, limit int) ([]entity.ScheduledJob, error) {
	if limit <= 0 {
		limit = 20
	}
	var jobs []entity.ScheduledJob
	err := r.db.
		Where("enabled = ? AND is_running = ? AND next_run_at IS NOT NULL AND next_run_at <= ?", true, false, now).
		Order("next_run_at ASC").
		Limit(limit).
		Find(&jobs).Error
	return jobs, err
}

func (r *SQLiteScheduledJobRepository) ClaimDueJob(id string, now time.Time, nextRunAt *time.Time) (bool, error) {
	result := r.db.Model(&entity.ScheduledJob{}).
		Where("id = ? AND enabled = ? AND is_running = ? AND next_run_at IS NOT NULL AND next_run_at <= ?", id, true, false, now).
		Updates(map[string]any{
			"is_running":                true,
			"last_status":               "running",
			"last_error":                "",
			"last_run_at":               &now,
			"next_run_at":               nextRunAt,
			"run_count":                 gorm.Expr("run_count + ?", 1),
			"last_conversation_id":      "",
			"last_orchestration_job_id": "",
			"updated_at":                now,
		})
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

func (r *SQLiteScheduledJobRepository) ClaimJobNow(id string, now time.Time) (bool, error) {
	result := r.db.Model(&entity.ScheduledJob{}).
		Where("id = ? AND is_running = ?", id, false).
		Updates(map[string]any{
			"is_running":                true,
			"last_status":               "running",
			"last_error":                "",
			"last_run_at":               &now,
			"run_count":                 gorm.Expr("run_count + ?", 1),
			"last_conversation_id":      "",
			"last_orchestration_job_id": "",
			"updated_at":                now,
		})
	if result.Error != nil {
		return false, result.Error
	}
	return result.RowsAffected > 0, nil
}

func (r *SQLiteScheduledJobRepository) FinishJobRun(jobID string, status string, lastError string, conversationID string, orchestrationJobID string, now time.Time) error {
	result := r.db.Model(&entity.ScheduledJob{}).
		Where("id = ?", jobID).
		Updates(map[string]any{
			"is_running":                false,
			"last_status":               status,
			"last_error":                lastError,
			"last_conversation_id":      conversationID,
			"last_orchestration_job_id": orchestrationJobID,
			"updated_at":                now,
			"failure_count":             gorm.Expr("failure_count + ?", failureIncrement(status)),
		})
	return result.Error
}

func (r *SQLiteScheduledJobRepository) ResetOrphanedRunningJobs(now time.Time) error {
	return r.db.Model(&entity.ScheduledJob{}).
		Where("is_running = ?", true).
		Updates(map[string]any{
			"is_running":  false,
			"last_status": "interrupted",
			"last_error":  "Backend restarted while this schedule was marked running.",
			"updated_at":  now,
		}).Error
}

func (r *SQLiteScheduledJobRepository) CreateRun(run *entity.ScheduledJobRun) error {
	return r.db.Create(run).Error
}

func (r *SQLiteScheduledJobRepository) UpdateRun(run *entity.ScheduledJobRun) error {
	run.UpdatedAt = time.Now()
	return r.db.Save(run).Error
}

func (r *SQLiteScheduledJobRepository) GetRun(id string) (*entity.ScheduledJobRun, error) {
	var run entity.ScheduledJobRun
	if err := r.db.First(&run, "id = ?", id).Error; err != nil {
		return nil, err
	}
	return &run, nil
}

func (r *SQLiteScheduledJobRepository) ListRuns(jobID string, limit int) ([]entity.ScheduledJobRun, error) {
	if limit <= 0 {
		limit = 20
	}
	var runs []entity.ScheduledJobRun
	query := r.db.Order("created_at DESC").Limit(limit)
	if jobID != "" {
		query = query.Where("scheduled_job_id = ?", jobID)
	}
	err := query.Find(&runs).Error
	return runs, err
}

func (r *SQLiteScheduledJobRepository) ListRunsByStatus(statuses ...string) ([]entity.ScheduledJobRun, error) {
	var runs []entity.ScheduledJobRun
	if len(statuses) == 0 {
		return runs, nil
	}
	err := r.db.
		Where("status IN ?", statuses).
		Order("created_at ASC").
		Find(&runs).Error
	return runs, err
}

func failureIncrement(status string) int {
	switch status {
	case "failed", "cancelled", "interrupted":
		return 1
	default:
		return 0
	}
}
