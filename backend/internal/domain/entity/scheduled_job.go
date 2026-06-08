package entity

import "time"

type ScheduledJob struct {
	ID                     string     `json:"id" gorm:"primaryKey;type:varchar(36)"`
	Name                   string     `json:"name" gorm:"not null"`
	Description            string     `json:"description" gorm:"type:text"`
	Prompt                 string     `json:"prompt" gorm:"type:text;not null"`
	AgentID                string     `json:"agent_id" gorm:"index;type:varchar(36)"`
	Mode                   string     `json:"mode" gorm:"default:auto"`
	ScheduleType           string     `json:"schedule_type" gorm:"index;default:cron"`
	CronExpr               string     `json:"cron_expr"`
	IntervalSeconds        int        `json:"interval_seconds" gorm:"default:0"`
	Timezone               string     `json:"timezone" gorm:"default:Asia/Bangkok"`
	Enabled                bool       `json:"enabled" gorm:"index;default:true"`
	DeliveryChannel        string     `json:"delivery_channel" gorm:"default:email"`
	EmailTo                string     `json:"email_to" gorm:"type:text"`
	EmailSubject           string     `json:"email_subject"`
	MaxRuntimeSeconds      int        `json:"max_runtime_seconds" gorm:"default:1800"`
	IsRunning              bool       `json:"is_running" gorm:"index;default:false"`
	LastStatus             string     `json:"last_status" gorm:"index;default:idle"`
	LastError              string     `json:"last_error" gorm:"type:text"`
	LastRunAt              *time.Time `json:"last_run_at,omitempty"`
	NextRunAt              *time.Time `json:"next_run_at,omitempty" gorm:"index"`
	LastConversationID     string     `json:"last_conversation_id,omitempty" gorm:"type:varchar(36)"`
	LastOrchestrationJobID string     `json:"last_orchestration_job_id,omitempty" gorm:"type:varchar(36)"`
	RunCount               int        `json:"run_count" gorm:"default:0"`
	FailureCount           int        `json:"failure_count" gorm:"default:0"`
	CreatedAt              time.Time  `json:"created_at"`
	UpdatedAt              time.Time  `json:"updated_at"`
}

type ScheduledJobRun struct {
	ID                 string     `json:"id" gorm:"primaryKey;type:varchar(36)"`
	ScheduledJobID     string     `json:"scheduled_job_id" gorm:"index;type:varchar(36)"`
	Trigger            string     `json:"trigger" gorm:"index"`
	Status             string     `json:"status" gorm:"index"`
	ConversationID     string     `json:"conversation_id,omitempty" gorm:"type:varchar(36)"`
	OrchestrationJobID string     `json:"orchestration_job_id,omitempty" gorm:"index;type:varchar(36)"`
	EmailTo            string     `json:"email_to,omitempty" gorm:"type:text"`
	EmailSubject       string     `json:"email_subject,omitempty"`
	Result             string     `json:"result,omitempty" gorm:"type:text"`
	LastError          string     `json:"last_error,omitempty" gorm:"type:text"`
	StartedAt          *time.Time `json:"started_at,omitempty"`
	CompletedAt        *time.Time `json:"completed_at,omitempty"`
	EmailSentAt        *time.Time `json:"email_sent_at,omitempty"`
	CreatedAt          time.Time  `json:"created_at"`
	UpdatedAt          time.Time  `json:"updated_at"`
}
