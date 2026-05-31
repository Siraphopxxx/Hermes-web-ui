export interface Agent {
  id: string;
  name: string;
  url: string;
  model: string;
  role: string;
  description: string;
  capabilities?: string;
  allowed_agent_ids?: string;
  delegation_policy?: 'auto' | 'always' | 'disabled';
  max_depth?: number;
  max_child_calls?: number;
  max_parallel_calls?: number;
  timeout_seconds?: number;
  max_calls_per_minute?: number;
  max_calls_per_day?: number;
  max_tokens_per_day?: number;
  is_hub: boolean;
  has_api_key?: boolean;
  status: 'online' | 'offline' | 'unknown';
  created_at: string;
  updated_at: string;
}

export interface CreateAgentRequest {
  name: string;
  url: string;
  api_key?: string;
  model?: string;
  role?: string;
  description?: string;
  capabilities?: string;
  allowed_agent_ids?: string;
  delegation_policy?: 'auto' | 'always' | 'disabled';
  max_depth?: number;
  max_child_calls?: number;
  max_parallel_calls?: number;
  timeout_seconds?: number;
  max_calls_per_minute?: number;
  max_calls_per_day?: number;
  max_tokens_per_day?: number;
  is_hub?: boolean;
}

export interface HealthResponse {
  agent_id: string;
  status: 'online' | 'offline';
}
