package entity

import "time"

// Task stores a durable orchestration timeline entry for a conversation.
type Task struct {
	ID             string     `json:"id" gorm:"primaryKey;type:varchar(36)"`
	ConversationID string     `json:"conversation_id" gorm:"index;type:varchar(36)"`
	CallID         string     `json:"call_id,omitempty" gorm:"index;type:varchar(36)"`
	ParentCallID   string     `json:"parent_call_id,omitempty" gorm:"index;type:varchar(36)"`
	Round          int        `json:"round" gorm:"default:0"`
	Kind           string     `json:"kind" gorm:"index"`
	Status         string     `json:"status" gorm:"index"`
	FromAgent      string     `json:"from_agent,omitempty"`
	ToAgent        string     `json:"to_agent,omitempty"`
	ToRole         string     `json:"to_role,omitempty"`
	Label          string     `json:"label"`
	Detail         string     `json:"detail,omitempty"`
	Metadata       string     `json:"metadata,omitempty" gorm:"type:text"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}
