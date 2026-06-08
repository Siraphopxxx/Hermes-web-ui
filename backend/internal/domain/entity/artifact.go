package entity

import "time"

// Artifact stores metadata for a file or binary asset produced by an agent.
// The file bytes live in backend-controlled storage; SQLite keeps only metadata.
type Artifact struct {
	ID             string    `json:"id" gorm:"primaryKey;type:varchar(36)"`
	ConversationID string    `json:"conversation_id" gorm:"index;type:varchar(36)"`
	JobID          string    `json:"job_id,omitempty" gorm:"index;type:varchar(36)"`
	CallID         string    `json:"call_id,omitempty" gorm:"index;type:varchar(36)"`
	ParentCallID   string    `json:"parent_call_id,omitempty" gorm:"index;type:varchar(36)"`
	Round          int       `json:"round" gorm:"default:0"`
	AgentName      string    `json:"agent_name,omitempty"`
	Role           string    `json:"role,omitempty"`
	Filename       string    `json:"filename"`
	ArtifactType   string    `json:"type,omitempty" gorm:"column:type"`
	MIMEType       string    `json:"mime_type,omitempty"`
	SizeBytes      int64     `json:"size_bytes"`
	ChecksumSHA256 string    `json:"checksum_sha256,omitempty"`
	StoragePath    string    `json:"storage_path,omitempty"`
	SourcePath     string    `json:"source_path,omitempty"`
	Purpose        string    `json:"purpose,omitempty"`
	Preview        string    `json:"preview,omitempty" gorm:"type:text"`
	HowToRun       string    `json:"how_to_run,omitempty" gorm:"type:text"`
	Status         string    `json:"status" gorm:"index"`
	Metadata       string    `json:"metadata,omitempty" gorm:"type:text"`
	CreatedAt      time.Time `json:"created_at"`
	UpdatedAt      time.Time `json:"updated_at"`
}
