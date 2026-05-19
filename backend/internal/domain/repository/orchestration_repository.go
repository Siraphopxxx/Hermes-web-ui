package repository

import "hermes-backend/internal/domain/entity"

// AgentQuotaLimit describes coarse limits enforced before remote calls.
type AgentQuotaLimit struct {
	MaxCallsPerMinute int
	MaxCallsPerDay    int
	MaxTokensPerDay   int
}

// OrchestrationRepository persists job state and budget usage.
type OrchestrationRepository interface {
	CreateJob(job *entity.OrchestrationJob) error
	UpdateJob(job *entity.OrchestrationJob) error
	UpdateJobIfStatus(job *entity.OrchestrationJob, statuses ...string) (bool, error)
	CompleteJobWithMessage(job *entity.OrchestrationJob, message *entity.Message) (bool, error)
	ClaimQueuedJob(id string) (*entity.OrchestrationJob, bool, error)
	GetJobByID(id string) (*entity.OrchestrationJob, error)
	GetJobsByConversationID(conversationID string) ([]entity.OrchestrationJob, error)
	ListJobsByStatus(statuses ...string) ([]entity.OrchestrationJob, error)
	ListRecentJobs(limit int) ([]entity.OrchestrationJob, error)
	CountJobsByStatus() (map[string]int64, error)

	ReserveAgentUsage(agentID string, estimatedInputTokens int, limits AgentQuotaLimit) error
	AddAgentOutputUsage(agentID string, outputTokens int) error
	ListAgentUsageByDay(day string) ([]entity.AgentUsage, error)
}
