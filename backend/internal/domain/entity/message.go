package entity

import "time"

// Message represents a single chat message.
type Message struct {
	ID             string    `json:"id" gorm:"primaryKey;type:varchar(36)"`
	ConversationID string    `json:"conversation_id" gorm:"index;type:varchar(36)"`
	Role           string    `json:"role"` // "user" | "assistant" | "system"
	Content        string    `json:"content"`
	CreatedAt      time.Time `json:"created_at"`
}

// Conversation represents a chat conversation containing multiple messages.
type Conversation struct {
	ID        string    `json:"id" gorm:"primaryKey;type:varchar(36)"`
	AgentID   string    `json:"agent_id" gorm:"index;type:varchar(36)"`
	Title     string    `json:"title"`
	Messages  []Message `json:"messages" gorm:"foreignKey:ConversationID;constraint:OnDelete:CASCADE;"`
	Tasks     []Task    `json:"tasks" gorm:"foreignKey:ConversationID;constraint:OnDelete:CASCADE;"`
	CreatedAt time.Time `json:"created_at"`
	UpdatedAt time.Time `json:"updated_at"`
}
