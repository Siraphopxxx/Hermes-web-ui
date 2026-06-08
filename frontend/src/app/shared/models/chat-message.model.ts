export interface ChatMessage {
  id: string;
  role: 'user' | 'assistant' | 'system';
  content: string;
  timestamp: Date;
  isStreaming?: boolean;
  reasoning?: string;
  toolProgress?: { emoji: string; label: string }[];
  latencyMs?: number;
  tokenUsage?: { input: number; output: number; total: number };
}

export interface Conversation {
  id: string;
  agent_id?: string;
  title: string;
  messages: ChatMessage[];
  tasks?: OrchestrationTask[];
  created_at?: string;
  updated_at?: string;
  createdAt?: Date;
  updatedAt?: Date;
}

export type OrchestrationMode = 'auto' | 'parallel' | 'pipeline' | 'debate' | 'voting';

export interface ChatRequest {
  conversation_id?: string;
  agent_id?: string;
  orchestrate?: boolean;
  orchestration_mode?: OrchestrationMode;
  message: string;
  history?: { role: string; content: string }[];
}

export interface ChatResponse {
  success: boolean;
  data?: {
    reply: string;
  };
  error?: string;
}

export interface OrchestrationEvent {
  id: string;
  call_id?: string;
  parent_call_id?: string;
  kind: 'planning' | 'plan' | 'handoff' | 'result' | 'synthesis' | 'fallback' | string;
  status: 'queued' | 'running' | 'done' | 'error' | 'skipped' | 'cancelled' | string;
  round?: number;
  from_agent?: string;
  to_agent?: string;
  to_role?: string;
  label: string;
  detail?: string;
  full_detail?: string;
  timestamp: string;
}

export interface BlackboardEntry {
  id: string;
  call_id?: string;
  round?: number;
  agent_name?: string;
  role?: string;
  category?: string;
  key: string;
  label: string;
  content: string;
  status: string;
  metadata?: Record<string, any>;
  timestamp: string;
}

export interface OrchestrationArtifact {
  id: string;
  artifact_id?: string;
  call_id?: string;
  round?: number;
  agent_name?: string;
  role?: string;
  label: string;
  path?: string;
  type?: string;
  mime_type?: string;
  size_bytes?: number;
  checksum_sha256?: string;
  download_url?: string;
  source_path?: string;
  purpose?: string;
  content?: string;
  content_base64?: string;
  preview?: string;
  how_to_run?: string;
  status: string;
  metadata?: Record<string, any>;
  timestamp: string;
}

export interface OrchestrationTask {
  id: string;
  conversation_id: string;
  call_id?: string;
  parent_call_id?: string;
  round: number;
  kind: string;
  status: string;
  from_agent?: string;
  to_agent?: string;
  to_role?: string;
  label: string;
  detail?: string;
  metadata?: string;
  created_at: string;
  updated_at: string;
  completed_at?: string;
}

export interface OrchestrationJob {
  id: string;
  conversation_id: string;
  agent_id: string;
  mode: OrchestrationMode | string;
  status:
    | 'queued'
    | 'running'
    | 'completed'
    | 'failed'
    | 'paused'
    | 'pausing'
    | 'cancelled'
    | 'cancelling'
    | string;
  attempts: number;
  max_attempts: number;
  request_json?: string;
  result?: string;
  last_error?: string;
  started_at?: string;
  completed_at?: string;
  created_at: string;
  updated_at: string;
}

export interface OrchestrationReplay {
  conversation_id: string;
  jobs: OrchestrationJob[];
  tasks: OrchestrationTask[];
  artifacts?: StoredArtifact[];
}

export interface StoredArtifact {
  id: string;
  conversation_id: string;
  job_id?: string;
  call_id?: string;
  parent_call_id?: string;
  round: number;
  agent_name?: string;
  role?: string;
  filename: string;
  type?: string;
  mime_type?: string;
  size_bytes: number;
  checksum_sha256?: string;
  download_url?: string;
  source_path?: string;
  purpose?: string;
  preview?: string;
  how_to_run?: string;
  status: string;
  metadata?: string;
  created_at: string;
  updated_at: string;
}

export interface AgentUsage {
  id: string;
  agent_id: string;
  day: string;
  minute_window: string;
  calls_day: number;
  calls_minute: number;
  input_tokens_day: number;
  output_tokens_day: number;
  created_at: string;
  updated_at: string;
}

export interface OrchestrationMetrics {
  generated_at: string;
  job_status_counts: Record<string, number>;
  agent_usage: AgentUsage[];
  recent_jobs: OrchestrationJob[];
  queue_depth: number;
  total_jobs: number;
  active_jobs: number;
  completed_jobs: number;
  failed_jobs: number;
  success_rate: number;
  average_duration_ms: number;
  total_calls_today: number;
  total_input_tokens_day: number;
  total_output_tokens_day: number;
}
