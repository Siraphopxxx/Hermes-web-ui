import { Injectable } from '@angular/core';
import { API_ENDPOINTS } from '../../../core/constants/api.constants';
import { hermesFetchHeaders } from '../../../core/interceptors/hermes-auth.interceptor';
import { ScheduledJob, ScheduledJobPayload, ScheduledJobRun } from '../../../shared/models/scheduled-job.model';

interface APIResponse<T> {
  success: boolean;
  data?: T;
  error?: string;
}

@Injectable({ providedIn: 'root' })
export class ScheduledJobService {
  private cachedJobs: ScheduledJob[] = [];
  private cachedRuns = new Map<string, ScheduledJobRun[]>();

  getCachedJobs(): ScheduledJob[] {
    return [...this.cachedJobs];
  }

  getCachedRuns(jobId: string): ScheduledJobRun[] {
    return [...(this.cachedRuns.get(jobId) ?? [])];
  }

  async list(): Promise<ScheduledJob[]> {
    const result = (await this.request<ScheduledJob[]>(API_ENDPOINTS.scheduledJobs)) ?? [];
    this.cachedJobs = result;
    return result;
  }

  async create(payload: ScheduledJobPayload): Promise<ScheduledJob> {
    const job = await this.request<ScheduledJob>(API_ENDPOINTS.scheduledJobs, {
      method: 'POST',
      body: JSON.stringify(payload),
    });
    this.cachedJobs = [job, ...this.cachedJobs.filter((item) => item.id !== job.id)];
    return job;
  }

  async update(id: string, payload: Partial<ScheduledJobPayload>): Promise<ScheduledJob> {
    const job = await this.request<ScheduledJob>(`${API_ENDPOINTS.scheduledJobs}/${id}`, {
      method: 'PATCH',
      body: JSON.stringify(payload),
    });
    this.cachedJobs = this.cachedJobs.map((item) => (item.id === job.id ? job : item));
    return job;
  }

  async delete(id: string): Promise<void> {
    await this.request(`${API_ENDPOINTS.scheduledJobs}/${id}`, { method: 'DELETE' });
    this.cachedJobs = this.cachedJobs.filter((item) => item.id !== id);
    this.cachedRuns.delete(id);
  }

  async runNow(id: string): Promise<ScheduledJobRun> {
    const run = await this.request<ScheduledJobRun>(`${API_ENDPOINTS.scheduledJobs}/${id}/run`, {
      method: 'POST',
    });
    const runs = this.cachedRuns.get(id) ?? [];
    this.cachedRuns.set(id, [run, ...runs.filter((item) => item.id !== run.id)]);
    return run;
  }

  async runs(id: string, limit = 20): Promise<ScheduledJobRun[]> {
    const result = (await this.request<ScheduledJobRun[]>(`${API_ENDPOINTS.scheduledJobs}/${id}/runs?limit=${limit}`)) ?? [];
    this.cachedRuns.set(id, result);
    return result;
  }

  private async request<T = unknown>(url: string, init: RequestInit = {}): Promise<T> {
    const headers = hermesFetchHeaders({
      'Content-Type': 'application/json',
      ...(init.headers as Record<string, string> | undefined),
    });
    const response = await fetch(this.withCacheBuster(url, init.method), {
      ...init,
      headers,
      cache: init.cache ?? 'no-store',
    });
    const json = (await response.json().catch(() => ({}))) as APIResponse<T>;
    if (!response.ok || json.success === false) {
      throw new Error(json.error || `Request failed with status ${response.status}`);
    }
    return json.data as T;
  }

  private withCacheBuster(url: string, method?: string): string {
    if (method && method.toUpperCase() !== 'GET') {
      return url;
    }
    const separator = url.includes('?') ? '&' : '?';
    return `${url}${separator}_=${Date.now()}`;
  }
}
