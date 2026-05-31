package entity

import "time"

// Agent represents a registered Hermes Agent instance (a remote server).
type Agent struct {
	ID                string    `json:"id" gorm:"primaryKey;type:varchar(36)"`
	Name              string    `json:"name" gorm:"uniqueIndex;not null"`
	URL               string    `json:"url" gorm:"not null"`     // e.g. http://127.0.0.1:8642
	APIKey            string    `json:"-" gorm:"column:api_key"` // Hidden from JSON by default
	Model             string    `json:"model" gorm:"default:hermes-agent"`
	Role              string    `json:"role" gorm:"default:general"` // orchestrator, coder, researcher, general
	Description       string    `json:"description"`
	Capabilities      string    `json:"capabilities" gorm:"type:text"`         // comma-separated skills this agent can handle
	AllowedAgentIDs   string    `json:"allowed_agent_ids" gorm:"type:text"`    // comma-separated agent IDs this agent may call; empty = any
	DelegationPolicy  string    `json:"delegation_policy" gorm:"default:auto"` // auto, always, disabled
	MaxDepth          int       `json:"max_depth" gorm:"default:0"`            // 0 = system default
	MaxChildCalls     int       `json:"max_child_calls" gorm:"default:0"`      // 0 = system default
	MaxParallelCalls  int       `json:"max_parallel_calls" gorm:"default:0"`   // 0 = system default
	TimeoutSeconds    int       `json:"timeout_seconds" gorm:"default:0"`      // 0 = system default
	MaxCallsPerMinute int       `json:"max_calls_per_minute" gorm:"default:0"` // 0 = system default
	MaxCallsPerDay    int       `json:"max_calls_per_day" gorm:"default:0"`    // 0 = system default
	MaxTokensPerDay   int       `json:"max_tokens_per_day" gorm:"default:0"`   // approximate budget; 0 = system default
	IsHub             bool      `json:"is_hub" gorm:"default:false"`
	Status            string    `json:"status" gorm:"default:unknown"` // online, offline, unknown
	CreatedAt         time.Time `json:"created_at"`
	UpdatedAt         time.Time `json:"updated_at"`
}
