package repository

import (
	"time"

	"hermes-backend/internal/domain/entity"
)

type ScheduledJobRepository interface {
	CreateJob(job *entity.ScheduledJob) error
	UpdateJob(job *entity.ScheduledJob) error
	DeleteJob(id string) error
	GetJob(id string) (*entity.ScheduledJob, error)
	ListJobs() ([]entity.ScheduledJob, error)
	ListDueJobs(now time.Time, limit int) ([]entity.ScheduledJob, error)
	ClaimDueJob(id string, now time.Time, nextRunAt *time.Time) (bool, error)
	ClaimJobNow(id string, now time.Time) (bool, error)
	FinishJobRun(jobID string, status string, lastError string, conversationID string, orchestrationJobID string, now time.Time) error
	ResetOrphanedRunningJobs(now time.Time) error

	CreateRun(run *entity.ScheduledJobRun) error
	UpdateRun(run *entity.ScheduledJobRun) error
	GetRun(id string) (*entity.ScheduledJobRun, error)
	ListRuns(jobID string, limit int) ([]entity.ScheduledJobRun, error)
	ListRunsByStatus(statuses ...string) ([]entity.ScheduledJobRun, error)
}
