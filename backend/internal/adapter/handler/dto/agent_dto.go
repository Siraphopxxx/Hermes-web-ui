package dto

// CreateAgentRequest represents the request body for creating a new agent.
type CreateAgentRequest struct {
	Name              string `json:"name" validate:"required"`
	URL               string `json:"url" validate:"required"`
	APIKey            string `json:"api_key,omitempty"`
	Model             string `json:"model,omitempty"`
	Role              string `json:"role,omitempty"`
	Description       string `json:"description,omitempty"`
	Capabilities      string `json:"capabilities,omitempty"`
	AllowedAgentIDs   string `json:"allowed_agent_ids,omitempty"`
	DelegationPolicy  string `json:"delegation_policy,omitempty"`
	MaxDepth          int    `json:"max_depth,omitempty"`
	MaxChildCalls     int    `json:"max_child_calls,omitempty"`
	MaxParallelCalls  int    `json:"max_parallel_calls,omitempty"`
	TimeoutSeconds    int    `json:"timeout_seconds,omitempty"`
	MaxCallsPerMinute int    `json:"max_calls_per_minute,omitempty"`
	MaxCallsPerDay    int    `json:"max_calls_per_day,omitempty"`
	MaxTokensPerDay   int    `json:"max_tokens_per_day,omitempty"`
	IsHub             bool   `json:"is_hub,omitempty"`
}

// UpdateAgentRequest represents the request body for updating an agent.
type UpdateAgentRequest struct {
	Name              string `json:"name" validate:"required"`
	URL               string `json:"url" validate:"required"`
	APIKey            string `json:"api_key,omitempty"` // Empty = keep existing
	Model             string `json:"model,omitempty"`
	Role              string `json:"role,omitempty"`
	Description       string `json:"description,omitempty"`
	Capabilities      string `json:"capabilities,omitempty"`
	AllowedAgentIDs   string `json:"allowed_agent_ids,omitempty"`
	DelegationPolicy  string `json:"delegation_policy,omitempty"`
	MaxDepth          int    `json:"max_depth,omitempty"`
	MaxChildCalls     int    `json:"max_child_calls,omitempty"`
	MaxParallelCalls  int    `json:"max_parallel_calls,omitempty"`
	TimeoutSeconds    int    `json:"timeout_seconds,omitempty"`
	MaxCallsPerMinute int    `json:"max_calls_per_minute,omitempty"`
	MaxCallsPerDay    int    `json:"max_calls_per_day,omitempty"`
	MaxTokensPerDay   int    `json:"max_tokens_per_day,omitempty"`
	IsHub             bool   `json:"is_hub,omitempty"`
}

// AgentResponse represents the agent data sent back to the frontend.
// APIKey is deliberately excluded for security.
type AgentResponse struct {
	ID                string `json:"id"`
	Name              string `json:"name"`
	URL               string `json:"url"`
	Model             string `json:"model"`
	Role              string `json:"role"`
	Description       string `json:"description"`
	Capabilities      string `json:"capabilities"`
	AllowedAgentIDs   string `json:"allowed_agent_ids"`
	DelegationPolicy  string `json:"delegation_policy"`
	MaxDepth          int    `json:"max_depth"`
	MaxChildCalls     int    `json:"max_child_calls"`
	MaxParallelCalls  int    `json:"max_parallel_calls"`
	TimeoutSeconds    int    `json:"timeout_seconds"`
	MaxCallsPerMinute int    `json:"max_calls_per_minute"`
	MaxCallsPerDay    int    `json:"max_calls_per_day"`
	MaxTokensPerDay   int    `json:"max_tokens_per_day"`
	IsHub             bool   `json:"is_hub"`
	HasAPIKey         bool   `json:"has_api_key"`
	Status            string `json:"status"`
	CreatedAt         string `json:"created_at"`
	UpdatedAt         string `json:"updated_at"`
}

// HealthResponse represents the response for a health check.
type HealthResponse struct {
	AgentID string `json:"agent_id"`
	Status  string `json:"status"`
}
