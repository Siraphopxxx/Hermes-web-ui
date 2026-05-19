package dto

// ChatRequest represents the incoming chat request from the frontend.
type ChatRequest struct {
	ConversationID    string              `json:"conversation_id,omitempty"`
	AgentID           string              `json:"agent_id,omitempty"`
	Orchestrate       bool                `json:"orchestrate,omitempty"`
	OrchestrationMode string              `json:"orchestration_mode,omitempty"`
	Message           string              `json:"message" validate:"required,min=1"`
	History           []map[string]string `json:"history,omitempty"`
}

// ResponsesRequest represents the payload for the Responses API.
type ResponsesRequest struct {
	Model        string `json:"model"`
	Input        string `json:"input"`
	Instructions string `json:"instructions"`
	Stream       bool   `json:"stream"`
}

// ChatResponse represents the chat response sent to the frontend.
type ChatResponse struct {
	Reply string `json:"reply"`
}
