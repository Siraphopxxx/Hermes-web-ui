package entity

import "time"

// OrchestrationJob is a durable unit of multi-agent work.
type OrchestrationJob struct {
	ID             string     `json:"id" gorm:"primaryKey;type:varchar(36)"`
	ConversationID string     `json:"conversation_id" gorm:"index;type:varchar(36)"`
	AgentID        string     `json:"agent_id" gorm:"index;type:varchar(36)"`
	Mode           string     `json:"mode" gorm:"index"`
	Status         string     `json:"status" gorm:"index"`
	Attempts       int        `json:"attempts" gorm:"default:0"`
	MaxAttempts    int        `json:"max_attempts" gorm:"default:2"`
	RequestJSON    string     `json:"request_json" gorm:"type:text"`
	Result         string     `json:"result,omitempty" gorm:"type:text"`
	LastError      string     `json:"last_error,omitempty" gorm:"type:text"`
	StartedAt      *time.Time `json:"started_at,omitempty"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
}

// AgentUsage stores coarse per-agent call and token budgets.
type AgentUsage struct {
	ID              string    `json:"id" gorm:"primaryKey"`
	AgentID         string    `json:"agent_id" gorm:"index;type:varchar(36)"`
	Day             string    `json:"day" gorm:"index"`
	MinuteWindow    string    `json:"minute_window" gorm:"index"`
	CallsDay        int       `json:"calls_day"`
	CallsMinute     int       `json:"calls_minute"`
	InputTokensDay  int       `json:"input_tokens_day"`
	OutputTokensDay int       `json:"output_tokens_day"`
	CreatedAt       time.Time `json:"created_at"`
	UpdatedAt       time.Time `json:"updated_at"`
}
