import { Injectable, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable, map } from 'rxjs';
import { API_ENDPOINTS } from '../../../core/constants/api.constants';
import { Agent, CreateAgentRequest, HealthResponse } from '../../../shared/models/agent.model';

export interface ApiResponse<T> {
  success: boolean;
  data: T;
  error?: string;
}

@Injectable({
  providedIn: 'root'
})
export class AgentService {
  private http = inject(HttpClient);

  getAgents(): Observable<Agent[]> {
    return this.http.get<ApiResponse<Agent[]>>(API_ENDPOINTS.agents)
      .pipe(map(res => res.data));
  }

  getAgent(id: string): Observable<Agent> {
    return this.http.get<ApiResponse<Agent>>(`${API_ENDPOINTS.agents}/${id}`)
      .pipe(map(res => res.data));
  }

  createAgent(agent: CreateAgentRequest): Observable<Agent> {
    return this.http.post<ApiResponse<Agent>>(API_ENDPOINTS.agents, agent)
      .pipe(map(res => res.data));
  }

  updateAgent(id: string, agent: CreateAgentRequest): Observable<Agent> {
    return this.http.put<ApiResponse<Agent>>(`${API_ENDPOINTS.agents}/${id}`, agent)
      .pipe(map(res => res.data));
  }

  deleteAgent(id: string): Observable<void> {
    return this.http.delete<ApiResponse<void>>(`${API_ENDPOINTS.agents}/${id}`)
      .pipe(map(() => void 0));
  }

  checkHealth(id: string): Observable<HealthResponse> {
    return this.http.post<ApiResponse<HealthResponse>>(`${API_ENDPOINTS.agents}/${id}/health`, {})
      .pipe(map(res => res.data));
  }
}
