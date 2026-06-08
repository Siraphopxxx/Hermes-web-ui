import { OrchestrationMode } from './chat-message.model';

export type ScheduledJobStatus = 'idle' | 'running' | 'sent' | 'completed' | 'failed' | 'interrupted' | string;
export type ScheduledJobScheduleType = 'cron' | 'interval';
export type ScheduledJobDeliveryChannel = 'email' | 'none';

export interface ScheduledJob {
  id: string;
  name: string;
  description?: string;
  prompt: string;
  agent_id?: string;
  mode: OrchestrationMode | string;
  schedule_type: ScheduledJobScheduleType | string;
  cron_expr?: string;
  interval_seconds?: number;
  timezone: string;
  enabled: boolean;
  delivery_channel: ScheduledJobDeliveryChannel | string;
  email_to?: string[];
  email_subject?: string;
  max_runtime_seconds: number;
  is_running: boolean;
  last_status: ScheduledJobStatus;
  last_error?: string;
  last_run_at?: string;
  next_run_at?: string;
  last_conversation_id?: string;
  last_orchestration_job_id?: string;
  run_count: number;
  failure_count: number;
  created_at: string;
  updated_at: string;
}

export interface ScheduledJobRun {
  id: string;
  scheduled_job_id: string;
  trigger: 'manual' | 'schedule' | string;
  status: ScheduledJobStatus;
  conversation_id?: string;
  orchestration_job_id?: string;
  email_to?: string[];
  email_subject?: string;
  result?: string;
  last_error?: string;
  started_at?: string;
  completed_at?: string;
  email_sent_at?: string;
  created_at: string;
  updated_at: string;
}

export interface ScheduledJobPayload {
  name: string;
  description?: string;
  prompt: string;
  agent_id?: string;
  mode?: OrchestrationMode | string;
  schedule_type?: ScheduledJobScheduleType | string;
  cron_expr?: string;
  daily_time?: string;
  interval_seconds?: number;
  timezone?: string;
  enabled?: boolean;
  delivery_channel?: ScheduledJobDeliveryChannel | string;
  email_to?: string[];
  email_subject?: string;
  max_runtime_seconds?: number;
}
