import { Injectable, computed, signal } from '@angular/core';
import { BlackboardEntry, ChatMessage, Conversation, OrchestrationArtifact, OrchestrationEvent, OrchestrationJob, OrchestrationMetrics, OrchestrationMode } from '../../../shared/models/chat-message.model';
import { Agent } from '../../../shared/models/agent.model';

@Injectable({ providedIn: 'root' })
export class ChatStore {
  // State signals
  private readonly _messages = signal<ChatMessage[]>([]);
  private readonly _isLoading = signal(false);
  private readonly _currentStreamContent = signal('');
  private readonly _conversations = signal<Conversation[]>([]);
  private readonly _activeConversationId = signal<string | null>(null);
  private readonly _agents = signal<Agent[]>([]);
  private readonly _selectedAgentId = signal<string | null>(null);
  private readonly _orchestrationEnabled = signal(false);
  private readonly _orchestrationMode = signal<OrchestrationMode>('auto');
  private readonly _orchestrationEvents = signal<OrchestrationEvent[]>([]);
  private readonly _blackboardEntries = signal<BlackboardEntry[]>([]);
  private readonly _orchestrationArtifacts = signal<OrchestrationArtifact[]>([]);
  private readonly _orchestrationJobs = signal<OrchestrationJob[]>([]);
  private readonly _orchestrationMetrics = signal<OrchestrationMetrics | null>(null);
  private readonly _monitorLoading = signal(false);
  private readonly _monitorError = signal<string | null>(null);

  // Public readonly signals
  readonly messages = this._messages.asReadonly();
  readonly isLoading = this._isLoading.asReadonly();
  readonly currentStreamContent = this._currentStreamContent.asReadonly();
  readonly conversations = this._conversations.asReadonly();
  readonly activeConversationId = this._activeConversationId.asReadonly();
  readonly agents = this._agents.asReadonly();
  readonly selectedAgentId = this._selectedAgentId.asReadonly();
  readonly orchestrationEnabled = this._orchestrationEnabled.asReadonly();
  readonly orchestrationMode = this._orchestrationMode.asReadonly();
  readonly orchestrationEvents = this._orchestrationEvents.asReadonly();
  readonly blackboardEntries = this._blackboardEntries.asReadonly();
  readonly orchestrationArtifacts = this._orchestrationArtifacts.asReadonly();
  readonly orchestrationJobs = this._orchestrationJobs.asReadonly();
  readonly orchestrationMetrics = this._orchestrationMetrics.asReadonly();
  readonly monitorLoading = this._monitorLoading.asReadonly();
  readonly monitorError = this._monitorError.asReadonly();

  readonly selectedAgent = computed(() => 
    this._agents().find(a => a.id === this._selectedAgentId()) || null
  );

  readonly hasMessages = computed(() => this._messages().length > 0);
  readonly hasOrchestrationEvents = computed(() => this._orchestrationEvents().length > 0);
  readonly hasBlackboardEntries = computed(() => this._blackboardEntries().length > 0);
  readonly hasOrchestrationArtifacts = computed(() => this._orchestrationArtifacts().length > 0);
  readonly hasOrchestrationJobs = computed(() => this._orchestrationJobs().length > 0);

  addMessage(message: ChatMessage): void {
    this._messages.update((msgs) => [...msgs, message]);
  }

  updateLastAssistantMessage(content: string): void {
    this._messages.update((msgs) => {
      const updated = [...msgs];
      const lastIndex = updated.length - 1;
      if (lastIndex >= 0 && updated[lastIndex].role === 'assistant') {
        updated[lastIndex] = { ...updated[lastIndex], content, isStreaming: true };
      }
      return updated;
    });
  }

  updateLastAssistantReasoning(reasoningChunk: string): void {
    this._messages.update((msgs) => {
      const updated = [...msgs];
      const lastIndex = updated.length - 1;
      if (lastIndex >= 0 && updated[lastIndex].role === 'assistant') {
        const currentReasoning = updated[lastIndex].reasoning || '';
        updated[lastIndex] = { 
          ...updated[lastIndex], 
          reasoning: currentReasoning + reasoningChunk,
          isStreaming: true 
        };
      }
      return updated;
    });
  }

  updateLastAssistantTool(tool: { emoji: string; label: string }): void {
    this._messages.update((msgs) => {
      const updated = [...msgs];
      const lastIndex = updated.length - 1;
      if (lastIndex >= 0 && updated[lastIndex].role === 'assistant') {
        const currentTools = updated[lastIndex].toolProgress || [];
        updated[lastIndex] = { 
          ...updated[lastIndex], 
          toolProgress: [...currentTools, tool],
          isStreaming: true 
        };
      }
      return updated;
    });
  }

  finalizeLastAssistantMessage(): void {
    this._messages.update((msgs) => {
      const updated = [...msgs];
      const lastIndex = updated.length - 1;
      if (lastIndex >= 0 && updated[lastIndex].role === 'assistant') {
        updated[lastIndex] = { ...updated[lastIndex], isStreaming: false };
      }
      return updated;
    });
  }

  updateLastAssistantStats(latencyMs: number, tokenUsage?: { input: number; output: number; total: number }): void {
    this._messages.update((msgs) => {
      const updated = [...msgs];
      const lastIndex = updated.length - 1;
      if (lastIndex >= 0 && updated[lastIndex].role === 'assistant') {
        updated[lastIndex] = { 
          ...updated[lastIndex], 
          latencyMs,
          tokenUsage
        };
      }
      return updated;
    });
  }

  setLoading(loading: boolean): void {
    this._isLoading.set(loading);
  }

  clearMessages(): void {
    this._messages.set([]);
    this._activeConversationId.set(null);
    this.clearMonitorData(true);
  }

  setMessages(messages: ChatMessage[]): void {
    this._messages.set(messages);
  }

  setConversations(conversations: Conversation[]): void {
    this._conversations.set(conversations);
  }

  setActiveConversation(id: string | null): void {
    this._activeConversationId.set(id);
  }

  setAgents(agents: Agent[]): void {
    this._agents.set(agents);
    // Auto-select first agent if none selected
    if (!this._selectedAgentId() && agents.length > 0) {
      this._selectedAgentId.set(agents[0].id);
    }
  }

  setSelectedAgent(id: string | null): void {
    this._selectedAgentId.set(id);
  }

  setOrchestrationEnabled(enabled: boolean): void {
    this._orchestrationEnabled.set(enabled);
  }

  setOrchestrationMode(mode: OrchestrationMode): void {
    this._orchestrationMode.set(mode);
  }

  clearOrchestrationEvents(): void {
    this._orchestrationEvents.set([]);
    this._blackboardEntries.set([]);
    this._orchestrationArtifacts.set([]);
  }

  clearMonitorData(includeJobs = false): void {
    this.clearOrchestrationEvents();
    this._monitorError.set(null);
    if (includeJobs) {
      this._orchestrationJobs.set([]);
    }
  }

  setOrchestrationEvents(events: OrchestrationEvent[]): void {
    this._orchestrationEvents.set(events);
  }

  addOrchestrationEvent(event: OrchestrationEvent): void {
    this._orchestrationEvents.update((events) => [...events, event]);
  }

  setBlackboardEntries(entries: BlackboardEntry[]): void {
    this._blackboardEntries.set(entries);
  }

  setOrchestrationArtifacts(artifacts: OrchestrationArtifact[]): void {
    this._orchestrationArtifacts.set(artifacts);
  }

  addBlackboardEntry(entry: BlackboardEntry): void {
    this._blackboardEntries.update((entries) => {
      if (entries.some((item) => item.id === entry.id)) {
        return entries.map((item) => (item.id === entry.id ? entry : item));
      }
      return [...entries, entry];
    });
  }

  setOrchestrationJobs(jobs: OrchestrationJob[]): void {
    this._orchestrationJobs.set(jobs);
  }

  upsertOrchestrationJob(job: OrchestrationJob): void {
    this._orchestrationJobs.update((jobs) => {
      const exists = jobs.some((item) => item.id === job.id);
      const next = exists ? jobs.map((item) => (item.id === job.id ? job : item)) : [job, ...jobs];
      return next.sort((a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime());
    });
  }

  setOrchestrationMetrics(metrics: OrchestrationMetrics | null): void {
    this._orchestrationMetrics.set(metrics);
  }

  setMonitorLoading(loading: boolean): void {
    this._monitorLoading.set(loading);
  }

  setMonitorError(error: string | null): void {
    this._monitorError.set(error);
  }

  upsertAgent(agent: Agent): void {
    this._agents.update((agents) => {
      const exists = agents.some((item) => item.id === agent.id);
      if (!exists) {
        return [...agents, agent];
      }
      return agents.map((item) => (item.id === agent.id ? agent : item));
    });

    if (!this._selectedAgentId()) {
      this._selectedAgentId.set(agent.id);
    }
  }

  removeAgent(id: string): void {
    this._agents.update((agents) => agents.filter((agent) => agent.id !== id));
    if (this._selectedAgentId() === id) {
      const nextAgent = this._agents()[0] ?? null;
      this._selectedAgentId.set(nextAgent?.id ?? null);
      this.clearMessages();
    }
  }

  updateConversationTitle(id: string, title: string): void {
    this._conversations.update(convs => 
      convs.map(c => c.id === id ? { ...c, title } : c)
    );
  }

  addOrUpdateConversation(conversation: Conversation): void {
    this._conversations.update(convs => {
      const exists = convs.find(c => c.id === conversation.id);
      if (exists) {
        return convs.map(c => c.id === conversation.id ? conversation : c);
      }
      return [conversation, ...convs];
    });
  }
}
