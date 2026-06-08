import { Injectable } from '@angular/core';
import { API_ENDPOINTS } from '../../../core/constants/api.constants';
import { hermesFetchHeaders } from '../../../core/interceptors/hermes-auth.interceptor';
import {
  BlackboardEntry,
  ChatMessage,
  Conversation,
  OrchestrationArtifact,
  OrchestrationEvent,
  OrchestrationJob,
  OrchestrationMetrics,
  OrchestrationReplay,
  OrchestrationTask,
  StoredArtifact,
} from '../../../shared/models/chat-message.model';
import {
  artifactIdFromDownloadUrl,
  normalizeArtifactDownloadUrl,
} from '../../../shared/utils/artifact-url.util';
import { ChatStore } from '../state/chat.store';

interface LoadConversationOptions {
  refreshOnly?: boolean;
  showLoading?: boolean;
}

interface MonitorLoadOptions {
  background?: boolean;
}

@Injectable({ providedIn: 'root' })
export class ChatService {
  private abortController: AbortController | null = null;
  private activeJobId: string | null = null;
  private conversationLoadSeq = 0;
  private jobsLoadSeq = 0;
  private replayLoadSeq = 0;

  constructor(private store: ChatStore) {}

  async sendMessageStream(userMessage: string): Promise<void> {
    // Build history from existing messages
    const history = this.store
      .messages()
      .filter((m) => !m.isStreaming)
      .map((m) => ({ role: m.role, content: m.content }));

    const activeConvId = this.store.activeConversationId();
    this.store.clearMonitorData(false);

    // Add user message to store
    const userMsg: ChatMessage = {
      id: crypto.randomUUID(),
      role: 'user',
      content: userMessage,
      timestamp: new Date(),
    };
    this.store.addMessage(userMsg);

    // Add empty assistant message for streaming
    const assistantMsg: ChatMessage = {
      id: crypto.randomUUID(),
      role: 'assistant',
      content: '',
      timestamp: new Date(),
      isStreaming: true,
    };
    this.store.addMessage(assistantMsg);
    this.store.setLoading(true);

    try {
      this.abortController = new AbortController();
      const startTime = Date.now();

      if (this.store.orchestrationEnabled()) {
        await this.sendMessageJob(userMessage, history, activeConvId, startTime);
        return;
      }

      const response = await fetch(API_ENDPOINTS.chatStream, {
        method: 'POST',
        headers: hermesFetchHeaders({ 'Content-Type': 'application/json' }),
        body: JSON.stringify({
          message: userMessage,
          history,
          conversation_id: activeConvId,
          agent_id: this.store.selectedAgentId(),
          orchestrate: this.store.orchestrationEnabled(),
          orchestration_mode: this.store.orchestrationMode(),
        }),
        signal: this.abortController.signal,
      });

      if (!response.ok) {
        throw new Error(await this.readErrorMessage(response));
      }

      const reader = response.body?.getReader();
      if (!reader) throw new Error('No response body');

      const decoder = new TextDecoder();
      let accumulatedContent = '';
      let buffer = '';

      while (true) {
        const { done, value } = await reader.read();
        if (done) break;

        buffer += decoder.decode(value, { stream: true });

        // Process complete events separated by \n\n
        const events = buffer.split('\n\n');
        // Keep the last partial event in the buffer
        buffer = events.pop() || '';

        for (const event of events) {
          let eventType = 'message';
          const lines = event.split('\n');

          for (const line of lines) {
            if (line.startsWith('event: ')) {
              eventType = line.slice(7).trim();
            } else if (line.startsWith('data: ')) {
              const dataStr = line.slice(6).trim();
              if (dataStr === '[DONE]') continue;

              if (eventType === 'conversation.id') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.id) {
                    this.store.setActiveConversation(parsed.id);
                  }
                  if (parsed.agent_id) {
                    this.store.setSelectedAgent(parsed.agent_id);
                  }
                } catch (e) {}
              } else if (eventType === 'hermes.tool.progress') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.label) {
                    this.store.updateLastAssistantTool({
                      emoji: parsed.emoji || '⚙️',
                      label: parsed.label,
                    });
                  }
                } catch (e) {}
              } else if (eventType === 'hermes.orchestration.event') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.label) {
                    this.store.addOrchestrationEvent(parsed);
                  }
                } catch (e) {}
              } else if (eventType === 'hermes.blackboard.entry') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.id && parsed.key) {
                    this.store.addBlackboardEntry(parsed);
                  }
                } catch (e) {}
              } else if (eventType === 'response.output_text.delta') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.delta) {
                    accumulatedContent += parsed.delta;
                    this.store.updateLastAssistantMessage(accumulatedContent);
                  }
                } catch (e) {}
              } else if (eventType === 'response.reasoning.delta') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.delta) {
                    this.store.updateLastAssistantReasoning(parsed.delta);
                  }
                } catch (e) {}
              } else if (eventType === 'response.completed') {
                try {
                  const parsed = JSON.parse(dataStr);
                  if (parsed.response?.usage) {
                    const latencyMs = Date.now() - startTime;
                    this.store.updateLastAssistantStats(latencyMs, {
                      input: parsed.response.usage.input_tokens || 0,
                      output: parsed.response.usage.output_tokens || 0,
                      total: parsed.response.usage.total_tokens || 0,
                    });
                  }
                } catch (e) {}
              }
            }
          }
        }
      }

      this.store.finalizeLastAssistantMessage();
      // After stream complete, refresh conversations list to get new titles etc.
      this.loadConversations(this.store.selectedAgentId() ?? undefined);
      if (this.store.activeConversationId()) {
        this.loadOrchestrationJobs(this.store.activeConversationId() ?? undefined);
      }
    } catch (error: any) {
      if (error.name === 'AbortError') {
        this.store.finalizeLastAssistantMessage();
        return;
      }

      this.store.updateLastAssistantMessage(
        `⚠️ ${error?.message || 'ไม่สามารถเชื่อมต่อกับ AI ได้ กรุณาลองใหม่อีกครั้ง'}`,
      );
      this.store.finalizeLastAssistantMessage();
    } finally {
      this.store.setLoading(false);
      this.activeJobId = null;
      this.abortController = null;
    }
  }

  async loadConversations(agentId?: string): Promise<void> {
    try {
      const url = agentId
        ? `${API_ENDPOINTS.conversations}?agent_id=${agentId}`
        : API_ENDPOINTS.conversations;
      const response = await fetch(url, { headers: hermesFetchHeaders() });
      if (response.ok) {
        const result = await response.json();
        if (result.success) {
          this.store.setConversations(result.data);
        }
      }
    } catch (e) {
      console.error('Failed to load conversations', e);
    }
  }

  async loadConversationMessages(id: string, options: LoadConversationOptions = {}): Promise<void> {
    const refreshOnly = options.refreshOnly === true;
    const showLoading = options.showLoading ?? !refreshOnly;
    const requestSeq = refreshOnly ? 0 : ++this.conversationLoadSeq;

    if (refreshOnly && !this.isActiveConversation(id)) {
      return;
    }

    if (showLoading) {
      this.store.setLoading(true);
    }

    try {
      const response = await fetch(`${API_ENDPOINTS.conversations}/${id}`, {
        headers: hermesFetchHeaders(),
      });
      if (!response.ok) {
        throw new Error(await this.readErrorMessage(response));
      }

      const result = await response.json();
      if (!result.success || !result.data) {
        throw new Error('Conversation response was empty.');
      }

      if (refreshOnly && !this.isActiveConversation(id)) {
        return;
      }
      if (!refreshOnly && requestSeq !== this.conversationLoadSeq) {
        return;
      }

      const conversation = result.data;
      if (refreshOnly && !this.isActiveConversation(conversation.id)) {
        return;
      }

      this.store.setActiveConversation(conversation.id);
      if (conversation.agent_id) {
        this.store.setSelectedAgent(conversation.agent_id);
      }

      const messages: ChatMessage[] = conversation.messages.map((m: any) => ({
        id: m.id,
        role: m.role,
        content: m.content,
        timestamp: new Date(m.created_at),
      }));

      this.store.setMessages(messages);
      this.store.setOrchestrationEvents(this.mapTasksToEvents(conversation.tasks || []));
      this.store.setBlackboardEntries(this.mapTasksToBlackboardEntries(conversation.tasks || []));
      this.store.setOrchestrationArtifacts(this.mapTasksToArtifacts(conversation.tasks || []));
      this.store.setMonitorError(null);
      void this.loadOrchestrationJobs(conversation.id, { background: true });
      void this.loadOrchestrationReplay(conversation.id, { background: true });
    } catch (e) {
      console.error('Failed to load conversation messages', e);
      if (!refreshOnly || this.isActiveConversation(id)) {
        this.store.setMonitorError('Could not load monitor data for this chat.');
      }
    } finally {
      if (showLoading) {
        this.store.setLoading(false);
      }
    }
  }

  async deleteConversation(id: string): Promise<void> {
    try {
      const response = await fetch(`${API_ENDPOINTS.conversations}/${id}`, {
        method: 'DELETE',
        headers: hermesFetchHeaders(),
      });
      if (response.ok) {
        if (this.store.activeConversationId() === id) {
          this.store.clearMessages();
        }
        this.loadConversations(this.store.selectedAgentId() ?? undefined);
      }
    } catch (e) {
      console.error('Failed to delete conversation', e);
    }
  }

  async renameConversation(id: string, title: string): Promise<Conversation> {
    const cleanTitle = title.trim();
    if (!cleanTitle) {
      throw new Error('Chat title cannot be empty.');
    }

    const response = await fetch(`${API_ENDPOINTS.conversations}/${id}`, {
      method: 'PATCH',
      headers: hermesFetchHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({ title: cleanTitle }),
    });

    if (!response.ok) {
      throw new Error(await this.readErrorMessage(response));
    }

    const result = await response.json();
    if (!result.success || !result.data) {
      throw new Error('Rename response was empty.');
    }

    const conversation = result.data as Conversation;
    this.store.addOrUpdateConversation(conversation);
    return conversation;
  }

  startNewChat(): void {
    this.store.clearMessages();
  }

  cancelStream(): void {
    if (this.activeJobId) {
      const jobId = this.activeJobId;
      this.store.updateLastAssistantMessage('Job cancellation requested.');
      void this.controlOrchestrationJob(jobId, 'cancel');
    }
    this.abortController?.abort();
  }

  private async sendMessageJob(
    userMessage: string,
    history: { role: string; content: string }[],
    activeConvId: string | null,
    startTime: number,
  ): Promise<void> {
    const response = await fetch(API_ENDPOINTS.chatJobs, {
      method: 'POST',
      headers: hermesFetchHeaders({ 'Content-Type': 'application/json' }),
      body: JSON.stringify({
        message: userMessage,
        history,
        conversation_id: activeConvId,
        agent_id: this.store.selectedAgentId(),
        orchestrate: true,
        orchestration_mode: this.store.orchestrationMode(),
      }),
      signal: this.abortController?.signal,
    });

    if (!response.ok) {
      throw new Error(await this.readErrorMessage(response));
    }

    const result = await response.json();
    const jobId = result?.data?.job_id || result?.data?.job?.id;
    const conversationId = result?.data?.conversation_id || result?.data?.job?.conversation_id;
    if (!jobId || !conversationId) {
      throw new Error('Queued job response was missing job_id or conversation_id');
    }

    this.activeJobId = jobId;
    this.store.setActiveConversation(conversationId);
    if (result.data.job) {
      this.store.upsertOrchestrationJob(result.data.job as OrchestrationJob);
    }
    this.store.updateLastAssistantTool({ emoji: 'job', label: 'Queued orchestration job' });

    const job = await this.pollJobUntilTerminal(jobId, conversationId);
    const latencyMs = Date.now() - startTime;

    if (!this.isActiveConversation(conversationId)) {
      return;
    }

    if (job.status === 'completed') {
      this.store.updateLastAssistantMessage(job.result || 'Done.');
      this.store.updateLastAssistantStats(latencyMs);
      this.store.finalizeLastAssistantMessage();
      this.loadConversations(this.store.selectedAgentId() ?? undefined);
      void this.loadConversationMessages(conversationId, { refreshOnly: true, showLoading: false });
      return;
    }

    if (job.status === 'paused') {
      this.store.updateLastAssistantMessage('Job paused. Resume it from the Jobs tab.');
      this.store.finalizeLastAssistantMessage();
      return;
    }

    if (job.status === 'cancelled' || job.status === 'cancelling') {
      this.store.updateLastAssistantMessage('Job cancelled.');
      this.store.finalizeLastAssistantMessage();
      return;
    }

    throw new Error(job.last_error || `Job ended with status ${job.status}`);
  }

  private async pollJobUntilTerminal(
    jobId: string,
    conversationId: string,
  ): Promise<OrchestrationJob> {
    const terminalStatuses = new Set(['completed', 'failed', 'cancelled', 'paused']);
    const maxConsecutiveMisses = 10;
    const maxPollMs = 30 * 60 * 1000;
    const startedAt = Date.now();
    let consecutiveMisses = 0;

    while (true) {
      await this.delay(1200, this.abortController?.signal);
      if (Date.now() - startedAt > maxPollMs) {
        throw new Error('Orchestration job polling timed out.');
      }
      const job = await this.fetchJob(jobId, this.abortController?.signal);
      if (job) {
        consecutiveMisses = 0;
        if (this.isActiveConversation(conversationId)) {
          this.store.upsertOrchestrationJob(job);
        }
        this.loadMetrics();
      } else {
        consecutiveMisses++;
        if (consecutiveMisses >= maxConsecutiveMisses) {
          throw new Error('Orchestration job could not be found or backend is unavailable.');
        }
      }

      if (this.isActiveConversation(conversationId)) {
        await this.loadOrchestrationReplay(conversationId, { background: true });
      }

      if (job && terminalStatuses.has(job.status)) {
        return job;
      }
    }
  }

  private async fetchJob(jobId: string, signal?: AbortSignal): Promise<OrchestrationJob | null> {
    const response = await fetch(`${API_ENDPOINTS.chatJobs}/${jobId}`, {
      headers: hermesFetchHeaders(),
      signal,
    });
    if (!response.ok) {
      return null;
    }
    const result = await response.json();
    return result.success && result.data ? (result.data as OrchestrationJob) : null;
  }

  private delay(ms: number, signal?: AbortSignal): Promise<void> {
    return new Promise((resolve, reject) => {
      const timeout = window.setTimeout(resolve, ms);
      if (!signal) {
        return;
      }

      signal.addEventListener(
        'abort',
        () => {
          window.clearTimeout(timeout);
          reject(new DOMException('Aborted', 'AbortError'));
        },
        { once: true },
      );
    });
  }

  async loadOrchestrationJobs(
    conversationId = this.store.activeConversationId() ?? undefined,
    options: MonitorLoadOptions = {},
  ): Promise<void> {
    if (!conversationId) {
      this.store.setOrchestrationJobs([]);
      return;
    }

    const requestSeq = ++this.jobsLoadSeq;
    if (!options.background) {
      this.store.setMonitorLoading(true);
    }

    try {
      const response = await fetch(
        `${API_ENDPOINTS.chatJobs}?conversation_id=${encodeURIComponent(conversationId)}`,
        {
          headers: hermesFetchHeaders(),
        },
      );
      if (!response.ok) {
        throw new Error(await this.readErrorMessage(response));
      }
      const result = await response.json();
      if (result.success && Array.isArray(result.data)) {
        if (requestSeq !== this.jobsLoadSeq || !this.isActiveConversation(conversationId)) {
          return;
        }
        this.store.setOrchestrationJobs(this.sortJobs(result.data));
        this.store.setMonitorError(null);
      }
    } catch (e) {
      console.error('Failed to load orchestration jobs', e);
      if (this.isActiveConversation(conversationId)) {
        this.store.setMonitorError('Could not sync jobs for this chat.');
      }
    } finally {
      if (!options.background) {
        this.store.setMonitorLoading(false);
      }
    }
  }

  async loadOrchestrationReplay(
    conversationId = this.store.activeConversationId() ?? undefined,
    options: MonitorLoadOptions = {},
  ): Promise<void> {
    if (!conversationId) {
      this.store.clearMonitorData(true);
      return;
    }

    const requestSeq = ++this.replayLoadSeq;
    if (!options.background) {
      this.store.setMonitorLoading(true);
    }

    try {
      const response = await fetch(`${API_ENDPOINTS.conversations}/${conversationId}/replay`, {
        headers: hermesFetchHeaders(),
      });
      if (!response.ok) {
        throw new Error(await this.readErrorMessage(response));
      }
      const result = await response.json();
      const replay = result.data as OrchestrationReplay | undefined;
      if (result.success && replay) {
        if (requestSeq !== this.replayLoadSeq || !this.isActiveConversation(conversationId)) {
          return;
        }
        this.store.setOrchestrationJobs(this.sortJobs(replay.jobs || []));
        this.store.setOrchestrationEvents(this.mapTasksToEvents(replay.tasks || []));
        this.store.setBlackboardEntries(this.mapTasksToBlackboardEntries(replay.tasks || []));
        this.store.setOrchestrationArtifacts(
          this.mergeArtifacts(
            this.mapTasksToArtifacts(replay.tasks || []),
            this.mapStoredArtifacts(replay.artifacts || []),
          ),
        );
        this.store.setMonitorError(null);
      }
    } catch (e) {
      console.error('Failed to load orchestration replay', e);
      if (this.isActiveConversation(conversationId)) {
        this.store.setMonitorError('Could not sync timeline/workspace for this chat.');
      }
    } finally {
      if (!options.background) {
        this.store.setMonitorLoading(false);
      }
    }
  }

  async controlOrchestrationJob(
    jobId: string,
    action: 'cancel' | 'pause' | 'resume' | 'retry',
  ): Promise<void> {
    try {
      const response = await fetch(`${API_ENDPOINTS.chatJobs}/${jobId}/${action}`, {
        method: 'POST',
        headers: hermesFetchHeaders({ 'Content-Type': 'application/json' }),
      });
      if (!response.ok) {
        throw new Error(await this.readErrorMessage(response));
      }
      const result = await response.json();
      if (result.success && result.data) {
        const job = result.data as OrchestrationJob;
        if (this.isActiveConversation(job.conversation_id)) {
          this.store.upsertOrchestrationJob(job);
          this.store.setMonitorError(null);
        }
      }
      const conversationId = this.store.activeConversationId() ?? undefined;
      if (conversationId) {
        void this.loadOrchestrationJobs(conversationId, { background: true });
        void this.loadOrchestrationReplay(conversationId, { background: true });
      }
    } catch (e) {
      console.error(`Failed to ${action} orchestration job`, e);
      this.store.setMonitorError(`Could not ${action} this job.`);
    }
  }

  async loadMetrics(): Promise<void> {
    try {
      const response = await fetch(API_ENDPOINTS.metrics, {
        headers: hermesFetchHeaders(),
      });
      if (!response.ok) {
        return;
      }
      const result = await response.json();
      if (result.success && result.data) {
        this.store.setOrchestrationMetrics(result.data as OrchestrationMetrics);
      }
    } catch (e) {
      console.error('Failed to load orchestration metrics', e);
    }
  }

  private async readErrorMessage(response: Response): Promise<string> {
    try {
      const result = await response.json();
      if (result?.error) {
        return result.error;
      }
    } catch (e) {
      try {
        const text = await response.text();
        if (text) {
          return text;
        }
      } catch (inner) {}
    }
    return `HTTP error! status: ${response.status}`;
  }

  private mapTasksToEvents(tasks: OrchestrationTask[]): OrchestrationEvent[] {
    const eventsById = new Map<string, OrchestrationEvent>();

    for (const task of tasks) {
      if (task.kind === 'blackboard' || task.kind === 'artifact') {
        continue;
      }

      const timestamp = task.completed_at || task.updated_at || task.created_at;
      const metadata = this.parseTaskMetadata(task.metadata);
      eventsById.set(task.id, {
        id: task.id,
        call_id: task.call_id,
        parent_call_id: task.parent_call_id,
        kind: task.kind,
        status: task.status,
        round: task.round,
        from_agent: task.from_agent,
        to_agent: task.to_agent,
        to_role: task.to_role,
        label: task.round > 0 ? `Round ${task.round}: ${task.label}` : task.label,
        detail: task.detail,
        full_detail: metadata['full_detail'],
        timestamp,
      });
    }

    return [...eventsById.values()].sort((left, right) => {
      const leftTime = new Date(left.timestamp).getTime();
      const rightTime = new Date(right.timestamp).getTime();
      if (leftTime !== rightTime) {
        return leftTime - rightTime;
      }
      return (left.round || 0) - (right.round || 0);
    });
  }

  private mapTasksToBlackboardEntries(tasks: OrchestrationTask[]): BlackboardEntry[] {
    return tasks
      .filter((task) => task.kind === 'blackboard')
      .map((task) => ({
        id: task.id,
        call_id: task.call_id,
        round: task.round,
        agent_name: task.from_agent,
        role: task.to_role,
        category: this.blackboardCategoryFromTask(task),
        key: this.blackboardKeyFromTask(task),
        label: task.label,
        content: task.detail || '',
        status: task.status,
        metadata: this.parseTaskMetadata(task.metadata),
        timestamp: task.completed_at || task.updated_at || task.created_at,
      }));
  }

  private mapTasksToArtifacts(tasks: OrchestrationTask[]): OrchestrationArtifact[] {
    return tasks
      .filter((task) => task.kind === 'artifact')
      .flatMap((task) => {
        const metadata = this.parseTaskMetadata(task.metadata);
        const rawArtifact = metadata['artifact'];
        const artifact =
          rawArtifact && typeof rawArtifact === 'object'
            ? (rawArtifact as Record<string, any>)
            : {};
        const content = this.stringFromMetadata(artifact['content']);
        const contentBase64 = this.stringFromMetadata(artifact['content_base64']);
        const rawDownloadUrl =
          this.stringFromMetadata(artifact['download_url']) ||
          this.stringFromMetadata(metadata['download_url']);
        const artifactId =
          this.stringFromMetadata(artifact['id']) ||
          this.stringFromMetadata(metadata['artifact_id']) ||
          this.artifactIdFromDownloadUrl(rawDownloadUrl);
        const downloadUrl = this.downloadUrlForArtifact(rawDownloadUrl, artifactId);
        const path =
          this.stringFromMetadata(artifact['path']) ||
          this.stringFromMetadata(artifact['filename']) ||
          this.stringFromMetadata(artifact['name']);
        const type =
          this.stringFromMetadata(artifact['type']) || this.stringFromMetadata(artifact['kind']);
        const mimeType =
          this.stringFromMetadata(artifact['mime_type']) ||
          this.stringFromMetadata(metadata['mime_type']);
        const hasFilePayload = !!artifactId || !!downloadUrl || !!content || !!contentBase64;
        const hasFileIdentity = !!path && (!!type || !!mimeType || hasFilePayload);
        if (!hasFilePayload && !hasFileIdentity) {
          return [];
        }
        return [
          {
            id: task.id,
            artifact_id: artifactId,
            call_id: task.call_id,
            round: task.round,
            agent_name: task.from_agent,
            role: task.to_role,
            label: task.label,
            path,
            type,
            mime_type: mimeType,
            size_bytes:
              this.numberFromMetadata(artifact['size_bytes']) ||
              this.numberFromMetadata(metadata['size_bytes']),
            checksum_sha256:
              this.stringFromMetadata(artifact['checksum_sha256']) ||
              this.stringFromMetadata(metadata['checksum_sha256']),
            download_url: downloadUrl,
            source_path: this.stringFromMetadata(artifact['source_path']),
            purpose:
              this.stringFromMetadata(artifact['purpose']) ||
              this.stringFromMetadata(artifact['description']),
            content,
            content_base64: contentBase64,
            preview: this.stringFromMetadata(artifact['preview']) || task.detail || '',
            how_to_run: this.stringFromMetadata(artifact['how_to_run']),
            status: task.status,
            metadata,
            timestamp: task.completed_at || task.updated_at || task.created_at,
          },
        ];
      })
      .sort(
        (left, right) => new Date(right.timestamp).getTime() - new Date(left.timestamp).getTime(),
      );
  }

  private mapStoredArtifacts(artifacts: StoredArtifact[]): OrchestrationArtifact[] {
    return artifacts.map((artifact) => ({
      id: `stored-${artifact.id}`,
      artifact_id: artifact.id,
      call_id: artifact.call_id,
      round: artifact.round,
      agent_name: artifact.agent_name,
      role: artifact.role,
      label: artifact.filename,
      path: artifact.filename,
      type: artifact.type,
      mime_type: artifact.mime_type,
      size_bytes: artifact.size_bytes,
      checksum_sha256: artifact.checksum_sha256,
      download_url: this.downloadUrlForArtifact(artifact.download_url, artifact.id),
      source_path: artifact.source_path,
      purpose: artifact.purpose,
      content: '',
      preview: artifact.preview || '',
      how_to_run: artifact.how_to_run,
      status: artifact.status,
      metadata: this.parseTaskMetadata(artifact.metadata),
      timestamp: artifact.updated_at || artifact.created_at,
    }));
  }

  private mergeArtifacts(
    taskArtifacts: OrchestrationArtifact[],
    storedArtifacts: OrchestrationArtifact[],
  ): OrchestrationArtifact[] {
    const byKey = new Map<string, OrchestrationArtifact>();
    for (const artifact of [...taskArtifacts, ...storedArtifacts]) {
      const key =
        artifact.artifact_id || `${artifact.call_id || ''}:${artifact.path || artifact.label}`;
      const existing = byKey.get(key);
      if (!existing) {
        byKey.set(key, artifact);
        continue;
      }
      byKey.set(key, {
        ...existing,
        ...artifact,
        content: existing.content || artifact.content,
        content_base64: existing.content_base64 || artifact.content_base64,
        preview: existing.preview || artifact.preview,
        download_url: this.downloadUrlForArtifact(
          artifact.download_url || existing.download_url,
          artifact.artifact_id || existing.artifact_id,
        ),
      });
    }
    return [...byKey.values()].sort(
      (left, right) => new Date(right.timestamp).getTime() - new Date(left.timestamp).getTime(),
    );
  }

  private blackboardCategoryFromTask(task: OrchestrationTask): string {
    const metadata = this.parseTaskMetadata(task.metadata);
    return metadata['category'] || metadata['type'] || 'agent_result';
  }

  private parseTaskMetadata(metadata?: string): Record<string, any> {
    if (!metadata) {
      return {};
    }
    try {
      const parsed = JSON.parse(metadata);
      return parsed && typeof parsed === 'object' ? parsed : {};
    } catch (e) {
      return {};
    }
  }

  private stringFromMetadata(value: unknown): string {
    return typeof value === 'string' ? value.trim() : '';
  }

  private numberFromMetadata(value: unknown): number | undefined {
    if (typeof value === 'number' && Number.isFinite(value)) {
      return value;
    }
    if (typeof value === 'string' && value.trim()) {
      const parsed = Number(value);
      return Number.isFinite(parsed) ? parsed : undefined;
    }
    return undefined;
  }

  private downloadUrlForArtifact(downloadUrl?: string, artifactId?: string): string | undefined {
    return normalizeArtifactDownloadUrl(downloadUrl, artifactId);
  }

  private artifactIdFromDownloadUrl(url?: string): string | undefined {
    return artifactIdFromDownloadUrl(url);
  }

  private blackboardKeyFromTask(task: OrchestrationTask): string {
    const shortID = task.call_id ? task.call_id.slice(0, 8) : task.id.slice(0, 8);
    const label = (task.label || 'entry')
      .toLowerCase()
      .replace(/[^a-z0-9]+/g, '_')
      .replace(/^_|_$/g, '');
    return `${label || 'entry'}_${shortID}`;
  }

  private sortJobs(jobs: OrchestrationJob[]): OrchestrationJob[] {
    return [...jobs].sort(
      (a, b) => new Date(b.created_at).getTime() - new Date(a.created_at).getTime(),
    );
  }

  private isActiveConversation(conversationId?: string | null): boolean {
    return !!conversationId && this.store.activeConversationId() === conversationId;
  }
}
