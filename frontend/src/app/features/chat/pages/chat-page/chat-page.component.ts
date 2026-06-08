import { Component, ElementRef, HostListener, ViewChild, effect } from '@angular/core';
import { CommonModule } from '@angular/common';
import { FormsModule } from '@angular/forms';
import { ActivatedRoute, Router } from '@angular/router';
import { ButtonModule } from 'primeng/button';
import { TextareaModule } from 'primeng/textarea';

import { ChatService } from '../../services/chat.service';
import { AgentService } from '../../services/agent.service';
import { ChatStore } from '../../state/chat.store';
import { ThemeService } from '../../../../core/services/theme.service';
import {
  HERMES_ADMIN_TOKEN_KEY,
  hermesFetchHeaders,
} from '../../../../core/interceptors/hermes-auth.interceptor';
import { MessageBubbleComponent } from '../../../../shared/components/message-bubble/message-bubble.component';
import { Agent, CreateAgentRequest } from '../../../../shared/models/agent.model';
import {
  AgentUsage,
  BlackboardEntry,
  Conversation,
  OrchestrationArtifact,
  OrchestrationEvent,
  OrchestrationJob,
  OrchestrationMode,
} from '../../../../shared/models/chat-message.model';
import { normalizeArtifactDownloadUrl } from '../../../../shared/utils/artifact-url.util';

type MonitorView = 'timeline' | 'chart' | 'workspace' | 'artifacts' | 'jobs';

interface MonitorGraphNode {
  id: string;
  name: string;
  role: string;
  status: MonitorGraphStatus;
  x: number;
  y: number;
  shortName: string;
  isHub: boolean;
}

interface MonitorGraphEdge {
  id: string;
  from: string;
  to: string;
  x1: number;
  y1: number;
  x2: number;
  y2: number;
  status: string;
  label: string;
}

interface MonitorGraphLayout {
  size: number;
  center: number;
  padding: number;
  firstRadius: number;
  ringGap: number;
  maxRadius: number;
  depth: number;
  rings: number[];
}

type MonitorGraphStatus = 'idle' | 'queued' | 'running' | 'done' | 'error' | 'cancelled';

interface MonitorNodeMeta {
  name: string;
  role: string;
  isHub: boolean;
  status: MonitorGraphStatus;
}

interface ActiveMonitorCall {
  callID: string;
  parentCallID?: string;
  from: string;
  to: string;
  status: MonitorGraphStatus;
  label: string;
  toRole?: string;
}

interface MonitorDetailModal {
  title: string;
  subtitle?: string;
  content: string;
  sizeLabel: string;
}

@Component({
  selector: 'app-chat-page',
  standalone: true,
  imports: [CommonModule, FormsModule, ButtonModule, TextareaModule, MessageBubbleComponent],
  templateUrl: './chat-page.component.html',
  styleUrl: './chat-page.component.scss',
})
export class ChatPageComponent {
  @ViewChild('messagesContainer') messagesContainer!: ElementRef;
  @ViewChild('timelineContainer') timelineContainer?: ElementRef<HTMLElement>;
  @ViewChild('sidebarPanel') sidebarPanel?: ElementRef<HTMLElement>;
  @ViewChild('agentsSection') agentsSection?: ElementRef<HTMLElement>;

  userInput = '';
  sidebarCollapsed = false;
  agentFormOpen = false;
  monitorCollapsed = false;
  isResizingAgents = false;
  isResizingSidebar = false;
  isResizingMonitor = false;
  agentsCollapsed = false;
  agentSectionHeight = 340;
  readonly agentsCollapsedHeight = 56;
  sidebarWidth = 320;
  monitorWidth = 340;
  monitorView: MonitorView = 'timeline';
  chatPinnedToLatest = true;
  timelinePinnedToLatest = true;
  graphZoom = 1;
  selectedMonitorNodeId: string | null = null;
  monitorDetail: MonitorDetailModal | null = null;
  draggingAgentId: string | null = null;
  dragOverAgentId: string | null = null;
  private readonly agentSectionHeightStorageKey = 'hermes.agentSectionHeight';
  private readonly agentsCollapsedStorageKey = 'hermes.agentsCollapsed';
  private readonly agentOrderStorageKey = 'hermes.agentOrder';
  private readonly sidebarWidthStorageKey = 'hermes.sidebarWidth';
  private readonly monitorWidthStorageKey = 'hermes.monitorWidth';
  private readonly agentSectionMinHeight = 220;
  private readonly lowerSidebarMinHeight = 190;
  private readonly sidebarMinWidth = 260;
  private readonly monitorMinWidth = 300;
  private readonly timelineAutoScrollThreshold = 80;
  private readonly chatMinWidth = 420;
  private agentResizeStartY = 0;
  private agentResizeStartHeight = 0;
  private sidebarResizeStartX = 0;
  private sidebarResizeStartWidth = 0;
  private monitorResizeStartX = 0;
  private monitorResizeStartWidth = 0;
  readonly orchestrationModes: { value: OrchestrationMode; label: string }[] = [
    { value: 'auto', label: 'Auto' },
    { value: 'parallel', label: 'Parallel' },
    { value: 'pipeline', label: 'Pipeline' },
    { value: 'debate', label: 'Debate' },
    { value: 'voting', label: 'Voting' },
  ];
  readonly defaultAgentLimits = {
    max_depth: 3,
    max_child_calls: 2,
    max_parallel_calls: 2,
    timeout_seconds: 90,
    max_calls_per_minute: 12,
    max_calls_per_day: 240,
    max_tokens_per_day: 200000,
  };
  readonly agentLimitMaximums = {
    max_depth: 8,
    max_child_calls: 8,
    max_parallel_calls: 8,
  };
  editingAgentId: string | null = null;
  editingAgent: Agent | null = null;
  isSavingAgent = false;
  healthCheckingAgentId: string | null = null;
  editingConversationId: string | null = null;
  editingConversationTitle = '';
  agentDraft: CreateAgentRequest = this.createEmptyAgentDraft();
  allowedCalleeIds = new Set<string>();
  adminTokenInput = '';
  adminTokenSaved = false;

  constructor(
    public store: ChatStore,
    public themeService: ThemeService,
    private chatService: ChatService,
    private agentService: AgentService,
    private route: ActivatedRoute,
    private router: Router,
  ) {
    // ⭐ Auto-scroll ทุกครั้งที่ messages เปลี่ยน (ระหว่าง streaming)
    effect(() => {
      this.store.messages();
      if (this.chatPinnedToLatest) {
        setTimeout(() => this.scrollToBottom(), 100);
      }
    });

    // ⭐ รีเฟรชรายการแชทเมื่อเปลี่ยน Agent
    effect(() => {
      const agentId = this.store.selectedAgentId();
      if (agentId) {
        this.chatService.loadConversations(agentId);
      }
    });

    effect(() => {
      const conversationId = this.store.activeConversationId();
      if (conversationId) {
        this.chatService.loadOrchestrationJobs(conversationId, { background: true });
        this.chatService.loadOrchestrationReplay(conversationId, { background: true });
      } else {
        this.store.clearMonitorData(true);
      }
    });

    effect(() => {
      const eventCount = this.store.orchestrationEvents().length;
      if (
        eventCount > 0 &&
        this.monitorView === 'timeline' &&
        !this.monitorCollapsed &&
        this.timelinePinnedToLatest
      ) {
        this.scrollTimelineToLatest();
      }
    });
  }

  ngOnInit() {
    this.restoreAgentsCollapsed();
    this.restoreAgentSectionHeight();
    this.restoreSidebarWidth();
    this.restoreMonitorWidth();
    this.restoreAdminToken();
    this.loadAgents();
    this.refreshMetrics();
    const conversationId =
      this.route.snapshot.queryParamMap.get('conversation_id') ||
      this.route.snapshot.queryParamMap.get('conversation');
    if (conversationId) {
      this.chatPinnedToLatest = true;
      setTimeout(() => this.chatService.loadConversationMessages(conversationId));
    }
  }

  openScheduledJobs(event: MouseEvent): void {
    event.preventDefault();
    this.router.navigate(['/scheduled'], {
      queryParams: { refresh: Date.now() },
    });
  }

  loadAgents(): void {
    this.agentService.getAgents().subscribe({
      next: (agents) => {
        this.store.setAgents(this.applyAgentOrder(agents));
      },
      error: (err) => console.error('Failed to load agents', err),
    });
  }

  selectAgent(id: string): void {
    this.store.setSelectedAgent(id);
    this.store.clearMessages(); // ล้างหน้าจอแชทเมื่อเปลี่ยนเครื่อง
  }

  openCreateAgent(): void {
    this.editingAgentId = null;
    this.editingAgent = null;
    this.agentDraft = this.createEmptyAgentDraft();
    this.resetAllowedCallees(this.agentDraft.allowed_agent_ids || '');
    this.agentFormOpen = true;
  }

  openEditAgent(event: Event, agent: Agent): void {
    event.stopPropagation();
    this.editingAgentId = agent.id;
    this.editingAgent = agent;
    this.agentDraft = {
      name: agent.name,
      url: agent.url,
      api_key: '',
      model: agent.model,
      role: agent.role,
      description: agent.description,
      capabilities: agent.capabilities || '',
      allowed_agent_ids: agent.allowed_agent_ids || '',
      delegation_policy: agent.delegation_policy || 'auto',
      max_depth: agent.max_depth || this.defaultAgentLimits.max_depth,
      max_child_calls: agent.max_child_calls || this.defaultAgentLimits.max_child_calls,
      max_parallel_calls: agent.max_parallel_calls || this.defaultAgentLimits.max_parallel_calls,
      timeout_seconds: agent.timeout_seconds || this.defaultAgentLimits.timeout_seconds,
      max_calls_per_minute:
        agent.max_calls_per_minute || this.defaultAgentLimits.max_calls_per_minute,
      max_calls_per_day: agent.max_calls_per_day || this.defaultAgentLimits.max_calls_per_day,
      max_tokens_per_day: agent.max_tokens_per_day || this.defaultAgentLimits.max_tokens_per_day,
      is_hub: agent.is_hub,
    };
    this.resetAllowedCallees(agent.allowed_agent_ids || '');
    this.agentFormOpen = true;
  }

  closeAgentForm(): void {
    this.agentFormOpen = false;
    this.editingAgentId = null;
    this.editingAgent = null;
    this.agentDraft = this.createEmptyAgentDraft();
  }

  saveAgent(): void {
    if (!this.agentDraft.name?.trim() || !this.agentDraft.url?.trim() || this.isSavingAgent) {
      return;
    }

    const payload: CreateAgentRequest = {
      ...this.agentDraft,
      name: this.agentDraft.name.trim(),
      url: this.agentDraft.url.trim(),
      api_key: this.agentDraft.api_key?.trim() || undefined,
      model: this.agentDraft.model?.trim() || 'hermes-agent',
      role: this.agentDraft.role?.trim() || 'general',
      description: this.agentDraft.description?.trim() || '',
      capabilities: this.agentDraft.capabilities?.trim() || '',
      allowed_agent_ids: this.serializeAllowedCallees(),
      delegation_policy: this.agentDraft.delegation_policy || 'auto',
      max_depth: this.limitNumber(this.agentDraft.max_depth, this.defaultAgentLimits.max_depth),
      max_child_calls: this.limitNumber(
        this.agentDraft.max_child_calls,
        this.defaultAgentLimits.max_child_calls,
      ),
      max_parallel_calls: this.limitNumber(
        this.agentDraft.max_parallel_calls,
        this.defaultAgentLimits.max_parallel_calls,
      ),
      timeout_seconds: this.limitNumber(
        this.agentDraft.timeout_seconds,
        this.defaultAgentLimits.timeout_seconds,
      ),
      max_calls_per_minute: this.limitNumber(
        this.agentDraft.max_calls_per_minute,
        this.defaultAgentLimits.max_calls_per_minute,
      ),
      max_calls_per_day: this.limitNumber(
        this.agentDraft.max_calls_per_day,
        this.defaultAgentLimits.max_calls_per_day,
      ),
      max_tokens_per_day: this.limitNumber(
        this.agentDraft.max_tokens_per_day,
        this.defaultAgentLimits.max_tokens_per_day,
      ),
      is_hub: !!this.agentDraft.is_hub,
    };

    this.isSavingAgent = true;
    const request$ = this.editingAgentId
      ? this.agentService.updateAgent(this.editingAgentId, payload)
      : this.agentService.createAgent(payload);

    request$.subscribe({
      next: (agent) => {
        this.store.upsertAgent(agent);
        this.store.setAgents(this.applyAgentOrder(this.store.agents()));
        this.persistAgentOrder();
        this.store.setSelectedAgent(agent.id);
        this.chatService.loadConversations(agent.id);
        this.closeAgentForm();
      },
      error: (err) => {
        console.error('Failed to save agent', err);
        this.isSavingAgent = false;
      },
      complete: () => {
        this.isSavingAgent = false;
      },
    });
  }

  allowedCalleeOptions(): Agent[] {
    return this.store.agents().filter((agent) => agent.id !== this.editingAgentId);
  }

  isCalleeAllowed(agentId: string): boolean {
    return this.allowedCalleeIds.has(agentId);
  }

  selectedCalleeCount(): number {
    return this.allowedCalleeOptions().filter((agent) => this.allowedCalleeIds.has(agent.id))
      .length;
  }

  allowedCalleeSummary(): string {
    const total = this.allowedCalleeOptions().length;
    const selected = this.selectedCalleeCount();
    if (total === 0) {
      return 'No other agents';
    }
    if (selected === total) {
      return 'All agents';
    }
    if (selected === 0) {
      return 'No agents';
    }
    return `${selected} of ${total} agents`;
  }

  selectAllCallees(): void {
    this.allowedCalleeIds = new Set(this.allowedCalleeOptions().map((agent) => agent.id));
    this.syncAllowedCalleeDraft();
  }

  clearAllowedCallees(): void {
    this.allowedCalleeIds = new Set<string>();
    this.syncAllowedCalleeDraft();
  }

  setAllowedCallee(agentId: string, checked: boolean): void {
    const next = new Set(this.allowedCalleeIds);
    if (checked) {
      next.add(agentId);
    } else {
      next.delete(agentId);
    }
    this.allowedCalleeIds = next;
    this.syncAllowedCalleeDraft();
  }

  resetAgentLimits(): void {
    this.agentDraft = {
      ...this.agentDraft,
      max_depth: this.defaultAgentLimits.max_depth,
      max_child_calls: this.defaultAgentLimits.max_child_calls,
      max_parallel_calls: this.defaultAgentLimits.max_parallel_calls,
      timeout_seconds: this.defaultAgentLimits.timeout_seconds,
      max_calls_per_minute: this.defaultAgentLimits.max_calls_per_minute,
      max_calls_per_day: this.defaultAgentLimits.max_calls_per_day,
      max_tokens_per_day: this.defaultAgentLimits.max_tokens_per_day,
    };
  }

  deleteAgent(event: Event, agent: Agent): void {
    event.stopPropagation();
    if (
      !confirm(
        `Delete agent "${agent.name}"? Chat history will stay in the database but this agent will disappear from the selector.`,
      )
    ) {
      return;
    }

    this.agentService.deleteAgent(agent.id).subscribe({
      next: () => {
        this.store.removeAgent(agent.id);
        this.persistAgentOrder();
        this.chatService.loadConversations(this.store.selectedAgentId() ?? undefined);
        if (this.editingAgentId === agent.id) {
          this.closeAgentForm();
        }
      },
      error: (err) => console.error('Failed to delete agent', err),
    });
  }

  checkAgentHealth(event: Event, agent: Agent): void {
    event.stopPropagation();
    this.healthCheckingAgentId = agent.id;
    this.agentService.checkHealth(agent.id).subscribe({
      next: () => this.loadAgents(),
      error: (err) => {
        console.error('Failed to check agent health', err);
        this.healthCheckingAgentId = null;
      },
      complete: () => {
        this.healthCheckingAgentId = null;
      },
    });
  }

  startAgentDrag(event: DragEvent, agentId: string): void {
    event.stopPropagation();
    this.draggingAgentId = agentId;
    this.dragOverAgentId = null;
    event.dataTransfer?.setData('text/plain', agentId);
    if (event.dataTransfer) {
      event.dataTransfer.effectAllowed = 'move';
    }
  }

  onAgentDragOver(event: DragEvent, agentId: string): void {
    const draggingId = this.draggingAgentId;
    if (!draggingId || draggingId === agentId) {
      return;
    }

    event.preventDefault();
    if (event.dataTransfer) {
      event.dataTransfer.dropEffect = 'move';
    }
    this.dragOverAgentId = agentId;
  }

  onAgentDragLeave(agentId: string): void {
    if (this.dragOverAgentId === agentId) {
      this.dragOverAgentId = null;
    }
  }

  dropAgent(event: DragEvent, targetAgentId: string): void {
    event.preventDefault();
    event.stopPropagation();
    const sourceAgentId = this.draggingAgentId || event.dataTransfer?.getData('text/plain') || '';
    this.reorderAgent(sourceAgentId, targetAgentId);
    this.endAgentDrag();
  }

  endAgentDrag(): void {
    this.draggingAgentId = null;
    this.dragOverAgentId = null;
  }

  toggleOrchestration(): void {
    this.setOrchestrationMode(!this.store.orchestrationEnabled());
  }

  setOrchestrationMode(enabled: boolean): void {
    if (this.store.orchestrationEnabled() === enabled) {
      return;
    }

    this.store.setOrchestrationEnabled(enabled);
    this.monitorCollapsed = false;
    this.setSidebarWidth(this.sidebarWidth);
    this.setMonitorWidth(this.monitorWidth);
  }

  setOrchestrationPolicyMode(mode: string): void {
    this.store.setOrchestrationMode(mode as OrchestrationMode);
  }

  ngAfterViewInit() {
    this.scrollToBottom(true);
  }

  sendMessage(): void {
    if (!this.userInput.trim() || this.store.isLoading()) return;

    const message = this.userInput.trim();
    this.userInput = '';
    this.chatPinnedToLatest = true;
    this.scrollToBottom(true);
    this.chatService.sendMessageStream(message);
  }

  stopGenerating(): void {
    this.chatService.cancelStream();
  }

  newChat(): void {
    this.chatPinnedToLatest = true;
    this.chatService.startNewChat();
  }

  loadChat(id: string): void {
    this.chatPinnedToLatest = true;
    this.chatService.loadConversationMessages(id);
  }

  deleteChat(event: Event, id: string): void {
    event.stopPropagation();
    this.chatService.deleteConversation(id);
  }

  startRenameConversation(event: Event, conversation: Conversation): void {
    event.preventDefault();
    event.stopPropagation();
    this.editingConversationId = conversation.id;
    this.editingConversationTitle = conversation.title || '';

    setTimeout(() => {
      const input = document.getElementById('conversation-title-editor') as HTMLInputElement | null;
      input?.focus();
      input?.select();
    });
  }

  saveConversationTitle(event: Event, id: string): void {
    event.preventDefault();
    event.stopPropagation();

    if (this.editingConversationId !== id) {
      return;
    }

    const nextTitle = this.editingConversationTitle.trim();
    const current = this.store.conversations().find((conversation) => conversation.id === id);
    const previousTitle = current?.title || 'Untitled Chat';
    this.cancelRenameConversation();

    if (!nextTitle || nextTitle === previousTitle) {
      return;
    }

    this.store.updateConversationTitle(id, nextTitle);
    void this.chatService.renameConversation(id, nextTitle).catch((err) => {
      console.error('Failed to rename conversation', err);
      this.store.updateConversationTitle(id, previousTitle);
    });
  }

  cancelRenameConversation(event?: Event): void {
    event?.preventDefault();
    event?.stopPropagation();
    this.editingConversationId = null;
    this.editingConversationTitle = '';
  }

  onConversationTitleKeydown(event: KeyboardEvent, id: string): void {
    event.stopPropagation();
    if (event.key === 'Enter') {
      this.saveConversationTitle(event, id);
      return;
    }
    if (event.key === 'Escape') {
      this.cancelRenameConversation(event);
    }
  }

  toggleSidebar(): void {
    this.sidebarCollapsed = !this.sidebarCollapsed;
    this.isResizingSidebar = false;
  }

  toggleMonitorCollapsed(): void {
    if (!this.store.orchestrationEnabled()) {
      return;
    }

    this.monitorCollapsed = !this.monitorCollapsed;

    if (!this.monitorCollapsed && this.monitorView === 'timeline') {
      this.timelinePinnedToLatest = true;
      this.scrollTimelineToLatest(true);
    }
  }

  toggleAgentsCollapsed(): void {
    this.agentsCollapsed = !this.agentsCollapsed;

    if (this.agentsCollapsed) {
      this.isResizingAgents = false;
    }

    this.persistAgentsCollapsed();
  }

  startAgentResize(event: PointerEvent): void {
    if (this.agentsCollapsed) {
      return;
    }

    if (event.button > 0) {
      return;
    }

    event.preventDefault();
    this.isResizingAgents = true;
    this.agentResizeStartY = event.clientY;
    this.agentResizeStartHeight = this.agentSectionHeight;
  }

  startMonitorResize(event: PointerEvent): void {
    if (this.monitorCollapsed || !this.store.orchestrationEnabled()) {
      return;
    }

    if (event.button > 0) {
      return;
    }

    event.preventDefault();
    this.isResizingMonitor = true;
    this.monitorResizeStartX = event.clientX;
    this.monitorResizeStartWidth = this.monitorWidth;
  }

  startSidebarResize(event: PointerEvent): void {
    if (this.sidebarCollapsed) {
      return;
    }

    if (event.button > 0) {
      return;
    }

    event.preventDefault();
    this.isResizingSidebar = true;
    this.sidebarResizeStartX = event.clientX;
    this.sidebarResizeStartWidth = this.sidebarWidth;
  }

  onAgentResizeKeydown(event: KeyboardEvent): void {
    const step = event.shiftKey ? 48 : 24;

    if (event.key === 'ArrowUp') {
      event.preventDefault();
      this.setAgentSectionHeight(this.agentSectionHeight - step);
      return;
    }

    if (event.key === 'ArrowDown') {
      event.preventDefault();
      this.setAgentSectionHeight(this.agentSectionHeight + step);
    }
  }

  onMonitorResizeKeydown(event: KeyboardEvent): void {
    const step = event.shiftKey ? 64 : 32;

    if (event.key === 'ArrowLeft') {
      event.preventDefault();
      this.setMonitorWidth(this.monitorWidth + step);
      return;
    }

    if (event.key === 'ArrowRight') {
      event.preventDefault();
      this.setMonitorWidth(this.monitorWidth - step);
    }
  }

  onSidebarResizeKeydown(event: KeyboardEvent): void {
    const step = event.shiftKey ? 64 : 32;

    if (event.key === 'ArrowLeft') {
      event.preventDefault();
      this.setSidebarWidth(this.sidebarWidth - step);
      return;
    }

    if (event.key === 'ArrowRight') {
      event.preventDefault();
      this.setSidebarWidth(this.sidebarWidth + step);
    }
  }

  @HostListener('window:pointermove', ['$event'])
  onResizeMove(event: PointerEvent): void {
    if (!this.isResizingAgents && !this.isResizingSidebar && !this.isResizingMonitor) {
      return;
    }

    event.preventDefault();

    if (this.isResizingAgents) {
      const nextHeight = this.agentResizeStartHeight + event.clientY - this.agentResizeStartY;
      this.setAgentSectionHeight(nextHeight, false);
    }

    if (this.isResizingSidebar) {
      const nextWidth = this.sidebarResizeStartWidth + event.clientX - this.sidebarResizeStartX;
      this.setSidebarWidth(nextWidth, false);
    }

    if (this.isResizingMonitor) {
      const nextWidth = this.monitorResizeStartWidth + this.monitorResizeStartX - event.clientX;
      this.setMonitorWidth(nextWidth, false);
    }
  }

  @HostListener('window:pointerup')
  @HostListener('window:pointercancel')
  stopResize(): void {
    if (!this.isResizingAgents && !this.isResizingSidebar && !this.isResizingMonitor) {
      return;
    }

    if (this.isResizingAgents) {
      this.isResizingAgents = false;
      this.persistAgentSectionHeight();
    }

    if (this.isResizingSidebar) {
      this.isResizingSidebar = false;
      this.persistSidebarWidth();
    }

    if (this.isResizingMonitor) {
      this.isResizingMonitor = false;
      this.persistMonitorWidth();
    }
  }

  private setAgentSectionHeight(height: number, persist = true): void {
    this.agentSectionHeight = this.clampAgentSectionHeight(height);

    if (persist) {
      this.persistAgentSectionHeight();
    }
  }

  private clampAgentSectionHeight(height: number): number {
    const maxHeight = this.maxAgentSectionHeight();
    return Math.round(Math.min(maxHeight, Math.max(this.agentSectionMinHeight, height)));
  }

  private maxAgentSectionHeight(): number {
    const sidebarRect = this.sidebarPanel?.nativeElement.getBoundingClientRect();
    const agentsRect = this.agentsSection?.nativeElement.getBoundingClientRect();

    if (sidebarRect && agentsRect) {
      return Math.max(
        this.agentSectionMinHeight,
        sidebarRect.bottom - agentsRect.top - this.lowerSidebarMinHeight,
      );
    }

    if (typeof window === 'undefined') {
      return 420;
    }

    return Math.max(this.agentSectionMinHeight, window.innerHeight - 300);
  }

  private restoreAgentSectionHeight(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    const savedHeight = Number(localStorage.getItem(this.agentSectionHeightStorageKey));

    if (Number.isFinite(savedHeight) && savedHeight > 0) {
      this.agentSectionHeight = this.clampAgentSectionHeight(savedHeight);
    }
  }

  private persistAgentSectionHeight(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    localStorage.setItem(this.agentSectionHeightStorageKey, String(this.agentSectionHeight));
  }

  private setSidebarWidth(width: number, persist = true): void {
    this.sidebarWidth = this.clampSidebarWidth(width);

    if (persist) {
      this.persistSidebarWidth();
    }
  }

  private clampSidebarWidth(width: number): number {
    const maxWidth = this.maxSidebarWidth();
    return Math.round(Math.min(maxWidth, Math.max(this.sidebarMinWidth, width)));
  }

  private maxSidebarWidth(): number {
    if (typeof window === 'undefined') {
      return 520;
    }

    const monitorWidth = this.store.orchestrationEnabled()
      ? this.monitorCollapsed
        ? 54
        : this.monitorWidth
      : 0;
    const available = window.innerWidth - monitorWidth - this.chatMinWidth;
    return Math.max(this.sidebarMinWidth, Math.min(540, available));
  }

  private restoreSidebarWidth(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    const savedWidth = Number(localStorage.getItem(this.sidebarWidthStorageKey));

    if (Number.isFinite(savedWidth) && savedWidth > 0) {
      this.sidebarWidth = this.clampSidebarWidth(savedWidth);
    }
  }

  private persistSidebarWidth(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    localStorage.setItem(this.sidebarWidthStorageKey, String(this.sidebarWidth));
  }

  private setMonitorWidth(width: number, persist = true): void {
    this.monitorWidth = this.clampMonitorWidth(width);

    if (persist) {
      this.persistMonitorWidth();
    }
  }

  private clampMonitorWidth(width: number): number {
    const maxWidth = this.maxMonitorWidth();
    return Math.round(Math.min(maxWidth, Math.max(this.monitorMinWidth, width)));
  }

  private maxMonitorWidth(): number {
    if (typeof window === 'undefined') {
      return 720;
    }

    const sidebarWidth = this.sidebarCollapsed ? 44 : this.sidebarWidth;
    const available = window.innerWidth - sidebarWidth - this.chatMinWidth;

    return Math.max(this.monitorMinWidth, Math.min(760, available));
  }

  private restoreMonitorWidth(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    const savedWidth = Number(localStorage.getItem(this.monitorWidthStorageKey));

    if (Number.isFinite(savedWidth) && savedWidth > 0) {
      this.monitorWidth = this.clampMonitorWidth(savedWidth);
    }
  }

  private persistMonitorWidth(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    localStorage.setItem(this.monitorWidthStorageKey, String(this.monitorWidth));
  }

  private restoreAgentsCollapsed(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    this.agentsCollapsed = localStorage.getItem(this.agentsCollapsedStorageKey) === 'true';
  }

  private restoreAdminToken(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    this.adminTokenInput = localStorage.getItem(HERMES_ADMIN_TOKEN_KEY) || '';
    this.adminTokenSaved = !!this.adminTokenInput;
  }

  private persistAgentsCollapsed(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    localStorage.setItem(this.agentsCollapsedStorageKey, String(this.agentsCollapsed));
  }

  private reorderAgent(sourceAgentId: string, targetAgentId: string): void {
    if (!sourceAgentId || sourceAgentId === targetAgentId) {
      return;
    }

    const agents = [...this.store.agents()];
    const sourceIndex = agents.findIndex((agent) => agent.id === sourceAgentId);
    const targetIndex = agents.findIndex((agent) => agent.id === targetAgentId);
    if (sourceIndex < 0 || targetIndex < 0) {
      return;
    }

    const [movedAgent] = agents.splice(sourceIndex, 1);
    const insertIndex = agents.findIndex((agent) => agent.id === targetAgentId);
    agents.splice(insertIndex, 0, movedAgent);
    this.store.setAgents(agents);
    this.persistAgentOrder();
  }

  private applyAgentOrder(agents: Agent[]): Agent[] {
    const order = this.readAgentOrder();
    if (!order.length) {
      return agents;
    }

    const orderIndex = new Map(order.map((id, index) => [id, index]));
    return [...agents].sort((left, right) => {
      const leftIndex = orderIndex.get(left.id) ?? Number.MAX_SAFE_INTEGER;
      const rightIndex = orderIndex.get(right.id) ?? Number.MAX_SAFE_INTEGER;
      return leftIndex - rightIndex;
    });
  }

  private readAgentOrder(): string[] {
    if (typeof localStorage === 'undefined') {
      return [];
    }

    try {
      const parsed = JSON.parse(localStorage.getItem(this.agentOrderStorageKey) || '[]');
      return Array.isArray(parsed)
        ? parsed.filter((id): id is string => typeof id === 'string')
        : [];
    } catch {
      return [];
    }
  }

  private persistAgentOrder(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }

    localStorage.setItem(
      this.agentOrderStorageKey,
      JSON.stringify(this.store.agents().map((agent) => agent.id)),
    );
  }

  onKeyDown(event: KeyboardEvent): void {
    if (event.key === 'Enter' && !event.shiftKey) {
      event.preventDefault();
      this.sendMessage();
    }
  }

  onChatScroll(event: Event): void {
    const container = event.target as HTMLElement | null;
    if (!container) {
      return;
    }
    this.chatPinnedToLatest = this.isScrollNearBottom(container);
  }

  jumpChatToLatest(): void {
    this.chatPinnedToLatest = true;
    this.scrollToBottom(true);
  }

  setMonitorView(view: MonitorView): void {
    this.monitorView = view;
    if (view === 'jobs') {
      this.refreshOrchestrationJobs();
      this.refreshMetrics();
    } else {
      this.refreshOrchestrationReplay();
    }

    if (view === 'timeline') {
      this.timelinePinnedToLatest = true;
      this.scrollTimelineToLatest(true);
    }
  }

  refreshOrchestrationJobs(): void {
    this.chatService.loadOrchestrationJobs();
    this.refreshMetrics();
  }

  refreshOrchestrationReplay(): void {
    this.chatService.loadOrchestrationReplay();
    this.refreshMetrics();
  }

  refreshMetrics(): void {
    this.chatService.loadMetrics();
  }

  clearMonitor(): void {
    this.store.clearMonitorData(false);
    this.timelinePinnedToLatest = true;
    this.clearSelectedMonitorNode();
  }

  controlJob(job: OrchestrationJob, action: 'cancel' | 'pause' | 'resume' | 'retry'): void {
    this.chatService.controlOrchestrationJob(job.id, action);
    setTimeout(() => this.refreshMetrics(), 500);
  }

  canPauseJob(job: OrchestrationJob): boolean {
    return ['queued', 'running'].includes(job.status);
  }

  canResumeJob(job: OrchestrationJob): boolean {
    return job.status === 'paused';
  }

  canCancelJob(job: OrchestrationJob): boolean {
    return !['completed', 'failed', 'cancelled'].includes(job.status);
  }

  canRetryJob(job: OrchestrationJob): boolean {
    return ['failed', 'cancelled', 'completed'].includes(job.status);
  }

  jobPreview(job: OrchestrationJob): string {
    return job.last_error || job.result || 'No result yet.';
  }

  eventFullDetail(event: OrchestrationEvent): string {
    return event.full_detail || event.detail || '';
  }

  outputLengthLabel(preview?: string, full?: string): string {
    const previewLength = (preview || '').length;
    const fullLength = (full || preview || '').length;
    if (fullLength <= previewLength) {
      return `${fullLength} chars`;
    }
    return `preview ${previewLength} / full ${fullLength} chars`;
  }

  openMonitorDetail(title: string, content?: string, subtitle?: string): void {
    const cleanContent = (content || '').trim();
    if (!cleanContent) {
      return;
    }

    this.monitorDetail = {
      title,
      subtitle,
      content: cleanContent,
      sizeLabel: `${cleanContent.length} chars`,
    };
  }

  async openArtifactDetail(artifact: OrchestrationArtifact): Promise<void> {
    const content = await this.resolveArtifactText(artifact);
    this.openMonitorDetail(
      artifact.path || artifact.label,
      content,
      this.artifactSubtitle(artifact),
    );
  }

  closeMonitorDetail(): void {
    this.monitorDetail = null;
  }

  copyMonitorText(content?: string): void {
    const text = (content || '').trim();
    if (!text) {
      return;
    }

    if (typeof navigator !== 'undefined' && navigator.clipboard?.writeText) {
      void navigator.clipboard.writeText(text).catch(() => this.copyTextFallback(text));
      return;
    }

    this.copyTextFallback(text);
  }

  async copyArtifactText(artifact: OrchestrationArtifact): Promise<void> {
    const content = await this.resolveArtifactText(artifact);
    this.copyMonitorText(content);
  }

  canDownloadArtifact(artifact: OrchestrationArtifact): boolean {
    return !!this.artifactDownloadUrl(artifact) || !!this.inlineArtifactBlob(artifact);
  }

  async downloadArtifact(artifact: OrchestrationArtifact): Promise<void> {
    const url = this.artifactDownloadUrl(artifact);
    if (url) {
      try {
        const response = await fetch(url, { headers: hermesFetchHeaders() });
        if (!response.ok) {
          throw new Error(`Download failed (${response.status})`);
        }
        const blob = await response.blob();
        this.saveBlobAsFile(blob, artifact.path || artifact.label || 'artifact');
        return;
      } catch (error) {
        console.error('Failed to download artifact from backend', error);
        const inlineBlob = this.inlineArtifactBlob(artifact);
        if (inlineBlob) {
          this.saveBlobAsFile(inlineBlob, artifact.path || artifact.label || 'artifact');
          return;
        }
        window.open(url, '_blank', 'noopener');
        return;
      }
    }

    const fallbackBlob = this.inlineArtifactBlob(artifact);
    if (fallbackBlob) {
      this.saveBlobAsFile(fallbackBlob, artifact.path || artifact.label || 'artifact');
    }
  }

  private saveBlobAsFile(blob: Blob, filename: string): void {
    const objectUrl = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = objectUrl;
    link.download = filename || 'artifact';
    link.rel = 'noopener';
    document.body.appendChild(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(objectUrl), 1000);
  }

  private mimeTypeFromArtifact(artifact: OrchestrationArtifact): string {
    const type = `${artifact.type || ''} ${artifact.path || ''}`.toLowerCase();
    if (type.includes('html')) return 'text/html;charset=utf-8';
    if (type.includes('css')) return 'text/css;charset=utf-8';
    if (type.includes('json')) return 'application/json;charset=utf-8';
    if (type.includes('csv')) return 'text/csv;charset=utf-8';
    if (type.includes('markdown') || type.includes('.md')) return 'text/markdown;charset=utf-8';
    if (type.includes('javascript') || type.includes('.js')) return 'text/javascript;charset=utf-8';
    return 'text/plain;charset=utf-8';
  }

  private async resolveArtifactText(artifact: OrchestrationArtifact): Promise<string> {
    const existing = this.inlineArtifactText(artifact);
    if (existing) {
      return existing;
    }
    const url = this.artifactDownloadUrl(artifact);
    if (!url || !this.isTextArtifact(artifact)) {
      return this.artifactDisplayContent(artifact);
    }
    try {
      const response = await fetch(url, { headers: hermesFetchHeaders() });
      if (!response.ok) {
        throw new Error(`Fetch failed (${response.status})`);
      }
      return await response.text();
    } catch (error) {
      console.error('Failed to load artifact content', error);
      return this.artifactDisplayContent(artifact);
    }
  }

  private inlineArtifactText(artifact: OrchestrationArtifact): string {
    const content = (artifact.content || '').trim();
    if (content) {
      return content;
    }
    if (!this.isTextArtifact(artifact)) {
      return '';
    }
    const bytes = this.decodeArtifactBase64(artifact.content_base64);
    if (!bytes?.length) {
      return '';
    }
    try {
      return new TextDecoder('utf-8', { fatal: false }).decode(bytes).trim();
    } catch {
      return '';
    }
  }

  private inlineArtifactBlob(artifact: OrchestrationArtifact): Blob | undefined {
    const mimeType = artifact.mime_type || this.mimeTypeFromArtifact(artifact);
    const content = (artifact.content || '').trim();
    if (content) {
      return new Blob([content], { type: mimeType });
    }
    const bytes = this.decodeArtifactBase64(artifact.content_base64);
    return bytes?.length
      ? new Blob([this.arrayBufferFromBytes(bytes)], { type: mimeType })
      : undefined;
  }

  private arrayBufferFromBytes(bytes: Uint8Array): ArrayBuffer {
    const buffer = new ArrayBuffer(bytes.byteLength);
    new Uint8Array(buffer).set(bytes);
    return buffer;
  }

  private decodeArtifactBase64(value?: string): Uint8Array | undefined {
    let clean = (value || '').trim();
    if (!clean) {
      return undefined;
    }
    const commaIndex = clean.indexOf(',');
    if (commaIndex >= 0 && clean.slice(0, commaIndex).toLowerCase().includes('base64')) {
      clean = clean.slice(commaIndex + 1);
    }
    clean = clean.replace(/\s+/g, '');
    if (!clean) {
      return undefined;
    }
    const padding = clean.length % 4;
    if (padding) {
      clean += '='.repeat(4 - padding);
    }
    try {
      const binary = atob(clean.replace(/-/g, '+').replace(/_/g, '/'));
      const bytes = new Uint8Array(binary.length);
      for (let index = 0; index < binary.length; index += 1) {
        bytes[index] = binary.charCodeAt(index);
      }
      return bytes;
    } catch (error) {
      console.error('Failed to decode inline artifact base64', error);
      return undefined;
    }
  }

  private isTextArtifact(artifact: OrchestrationArtifact): boolean {
    const type =
      `${artifact.type || ''} ${artifact.mime_type || ''} ${artifact.path || ''}`.toLowerCase();
    return [
      'text',
      'html',
      'css',
      'javascript',
      'typescript',
      'json',
      'csv',
      'markdown',
      '.html',
      '.css',
      '.js',
      '.ts',
      '.json',
      '.csv',
      '.md',
      '.txt',
    ].some((marker) => type.includes(marker));
  }

  private artifactDownloadUrl(artifact: OrchestrationArtifact): string | undefined {
    return normalizeArtifactDownloadUrl(artifact.download_url, artifact.artifact_id);
  }

  saveAdminToken(): void {
    if (typeof localStorage === 'undefined') {
      return;
    }
    const token = this.adminTokenInput.trim();
    if (token) {
      localStorage.setItem(HERMES_ADMIN_TOKEN_KEY, token);
      this.adminTokenSaved = true;
    } else {
      localStorage.removeItem(HERMES_ADMIN_TOKEN_KEY);
      this.adminTokenSaved = false;
    }
    this.loadAgents();
    this.chatService.loadConversations(this.store.selectedAgentId() ?? undefined);
    this.refreshOrchestrationJobs();
  }

  clearAdminToken(): void {
    this.adminTokenInput = '';
    this.saveAdminToken();
  }

  jobStatusCount(status: string): number {
    return this.store.orchestrationMetrics()?.job_status_counts?.[status] || 0;
  }

  totalTokenUsage(): number {
    const metrics = this.store.orchestrationMetrics();
    return (metrics?.total_input_tokens_day || 0) + (metrics?.total_output_tokens_day || 0);
  }

  successRatePercent(): string {
    const rate = this.store.orchestrationMetrics()?.success_rate || 0;
    return `${Math.round(rate * 100)}%`;
  }

  formatDuration(ms?: number): string {
    if (!ms || ms <= 0) {
      return '-';
    }
    if (ms < 1000) {
      return `${ms} ms`;
    }
    return `${(ms / 1000).toFixed(1)} s`;
  }

  topAgentUsage(): AgentUsage[] {
    return (this.store.orchestrationMetrics()?.agent_usage || []).slice(0, 5);
  }

  agentNameById(id: string): string {
    return this.store.agents().find((agent) => agent.id === id)?.name || id;
  }

  agentUsageTokens(usage: AgentUsage): number {
    return usage.input_tokens_day + usage.output_tokens_day;
  }

  zoomGraph(delta: number): void {
    const nextZoom = this.graphZoom + delta;
    this.graphZoom = Math.min(4, Math.max(0.2, Number(nextZoom.toFixed(2))));
  }

  resetGraphZoom(): void {
    this.graphZoom = 1;
  }

  graphViewBox(layout?: MonitorGraphLayout): string {
    const graphLayout =
      layout ||
      this.createGraphLayout(
        this.activeMonitorHandoffs(),
        this.graphId(this.resolveGraphCenterName(), true),
      );
    const size = graphLayout.size / this.graphZoom;
    const origin = (graphLayout.size - size) / 2;
    return `${origin} ${origin} ${size} ${size}`;
  }

  onGraphWheel(event: WheelEvent): void {
    event.preventDefault();
    this.zoomGraph(event.deltaY < 0 ? 0.12 : -0.12);
  }

  selectMonitorNode(nodeId: string): void {
    this.selectedMonitorNodeId = this.selectedMonitorNodeId === nodeId ? null : nodeId;
  }

  clearSelectedMonitorNode(): void {
    this.selectedMonitorNodeId = null;
  }

  onTimelineScroll(event: Event): void {
    const container = event.target as HTMLElement | null;
    if (!container) {
      return;
    }
    this.timelinePinnedToLatest = this.isTimelineNearBottom(container);
  }

  jumpTimelineToLatest(): void {
    this.timelinePinnedToLatest = true;
    this.scrollTimelineToLatest(true);
  }

  selectedGraphNode(nodes: MonitorGraphNode[]): MonitorGraphNode | null {
    return nodes.find((node) => node.id === this.selectedMonitorNodeId) || null;
  }

  selectedMonitorNodeEvents(): OrchestrationEvent[] {
    const selectedId = this.selectedMonitorNodeId;
    if (!selectedId) {
      return [];
    }

    return this.store
      .orchestrationEvents()
      .filter(
        (event) =>
          this.graphId(event.from_agent || '', true) === selectedId ||
          this.graphId(event.to_agent || '', true) === selectedId,
      )
      .slice(-6)
      .reverse();
  }

  blackboardEntries(): BlackboardEntry[] {
    return [...this.store.blackboardEntries()].sort((a, b) => {
      const left = new Date(a.timestamp).getTime();
      const right = new Date(b.timestamp).getTime();
      return right - left;
    });
  }

  orchestrationArtifacts(): OrchestrationArtifact[] {
    return [...this.store.orchestrationArtifacts()].sort((a, b) => {
      const left = new Date(a.timestamp).getTime();
      const right = new Date(b.timestamp).getTime();
      return right - left;
    });
  }

  artifactDisplayContent(artifact: OrchestrationArtifact): string {
    return (
      artifact.content ||
      artifact.preview ||
      artifact.purpose ||
      artifact.download_url ||
      artifact.path ||
      ''
    );
  }

  artifactFileTitle(artifact: OrchestrationArtifact): string {
    const name = artifact.path || artifact.label || 'Artifact';
    if (artifact.download_url) {
      return `${name} is saved as a file`;
    }
    if ((artifact.content || '').trim()) {
      return `${name} is captured as inline file content`;
    }
    return `${name} artifact`;
  }

  artifactFileSummary(artifact: OrchestrationArtifact): string {
    const type = artifact.mime_type || artifact.type || 'file';
    const size = this.artifactSizeLabel(artifact);
    if (artifact.download_url) {
      return `Stored in the backend artifact store (${type}, ${size}). Use open to preview content or download to get the file.`;
    }
    if ((artifact.content || '').trim()) {
      return `Content was returned by the agent and stored by the UI as an artifact (${type}, ${size}). Use open or copy to inspect the full file.`;
    }
    if (artifact.preview) {
      return `Preview is available for this artifact (${type}, ${size}). Use open for details.`;
    }
    return `Artifact metadata is available (${type}, ${size}).`;
  }

  artifactSubtitle(artifact: OrchestrationArtifact): string {
    const parts = [
      artifact.agent_name || artifact.role,
      artifact.type,
      artifact.mime_type,
      artifact.path,
    ].filter(Boolean);
    return parts.join(' / ');
  }

  artifactSizeLabel(artifact: OrchestrationArtifact): string {
    if (!artifact.size_bytes || artifact.size_bytes <= 0) {
      return this.outputLengthLabel(this.artifactDisplayContent(artifact));
    }
    const units = ['B', 'KB', 'MB', 'GB'];
    let size = artifact.size_bytes;
    let unit = 0;
    while (size >= 1024 && unit < units.length - 1) {
      size = size / 1024;
      unit++;
    }
    return `${size >= 10 || unit === 0 ? size.toFixed(0) : size.toFixed(1)} ${units[unit]}`;
  }

  monitorGraph(): {
    nodes: MonitorGraphNode[];
    edges: MonitorGraphEdge[];
    layout: MonitorGraphLayout;
  } {
    const events = this.store.orchestrationEvents();
    const agents = this.store.agents();
    const centerName = this.resolveGraphCenterName();
    const nodeMeta = new Map<string, MonitorNodeMeta>();
    const activeHandoffs = this.activeMonitorHandoffs(events);

    const addNode = (
      name?: string,
      fallbackRole = 'agent',
      isHub = false,
      status: MonitorGraphStatus = 'idle',
    ) => {
      const cleanName = this.normalizeGraphAgentName(name || '');
      if (!cleanName) {
        return;
      }

      const existingAgent = agents.find((agent) => agent.name === cleanName);
      const id = this.graphId(cleanName, false);
      const current = nodeMeta.get(id);
      const displayName = this.graphDisplayName(cleanName, current?.name);
      nodeMeta.set(id, {
        name: displayName,
        role: existingAgent?.role || current?.role || fallbackRole,
        isHub: isHub || current?.isHub || cleanName === this.normalizeGraphAgentName(centerName),
        status: this.mergeGraphStatus(current?.status || 'idle', status),
      });
    };

    addNode(centerName, 'orchestrator', true);
    for (const handoff of activeHandoffs) {
      addNode(handoff.from, 'agent', handoff.from === centerName);
      addNode(handoff.to, handoff.toRole || 'agent', false, handoff.status);
    }

    const centerId = this.graphId(centerName, true);
    const layout = this.createGraphLayout(activeHandoffs, centerId);
    const positions = this.layoutGraphPositions(centerId, nodeMeta, activeHandoffs, layout);
    const nodes = [...nodeMeta.entries()]
      .sort(
        (a, b) =>
          Number(b[0] === centerId) - Number(a[0] === centerId) ||
          a[1].name.localeCompare(b[1].name),
      )
      .map(([id, meta]) => {
        const position = positions.get(id) || { x: layout.center, y: layout.center };
        return this.createGraphNode(
          id,
          meta.name,
          meta.role,
          id === centerId ? 'idle' : meta.status,
          position.x,
          position.y,
          meta.isHub,
        );
      });

    const nodeById = new Map(nodes.map((node) => [node.id, node]));
    const edges: MonitorGraphEdge[] = [];

    for (const handoff of activeHandoffs) {
      const from = nodeById.get(this.graphId(handoff.from, true));
      const to = nodeById.get(this.graphId(handoff.to, true));
      if (!from || !to) {
        continue;
      }

      edges.push({
        id: handoff.callID,
        from: from.name,
        to: to.name,
        x1: from.x,
        y1: from.y,
        x2: to.x,
        y2: to.y,
        status: handoff.status,
        label: handoff.label,
      });
    }

    return {
      nodes,
      edges,
      layout,
    };
  }

  private activeMonitorHandoffs(events = this.store.orchestrationEvents()): ActiveMonitorCall[] {
    const activeHandoffs = new Map<string, ActiveMonitorCall>();

    for (const event of events) {
      if (event.kind === 'handoff' && event.from_agent && event.to_agent) {
        const edgeKey =
          event.call_id || this.handoffKey(event.from_agent, event.to_agent, event.round);
        if (this.isTerminalStatus(event.status)) {
          activeHandoffs.delete(edgeKey);
          continue;
        }

        activeHandoffs.set(edgeKey, {
          callID: edgeKey,
          parentCallID: event.parent_call_id,
          from: event.from_agent,
          to: event.to_agent,
          status: this.normalizeGraphStatus(event.status),
          label: event.label || event.kind,
          toRole: event.to_role,
        });
      }

      if (event.kind === 'result') {
        const edgeKey =
          event.call_id ||
          (event.from_agent && event.to_agent
            ? this.handoffKey(event.to_agent, event.from_agent, event.round)
            : '');
        if (edgeKey) {
          activeHandoffs.delete(edgeKey);
        }
      }
    }

    return [...activeHandoffs.values()];
  }

  private createGraphLayout(handoffs: ActiveMonitorCall[], centerId: string): MonitorGraphLayout {
    const depth = Math.max(1, this.maxGraphDepth(centerId, handoffs));
    const nodeCount = Math.max(1, handoffs.length + 1);
    const firstRadius = nodeCount > 8 ? 56 : 48;
    const ringGap = nodeCount > 8 ? 60 : 54;
    const padding = 60;
    const maxRadius = firstRadius + (depth - 1) * ringGap;
    const size = Math.max(220, Math.ceil((maxRadius + padding) * 2));
    const ringCount = Math.max(3, depth);
    const rings = Array.from({ length: ringCount }, (_, index) =>
      Math.round((maxRadius * (index + 1)) / ringCount),
    );

    return {
      size,
      center: size / 2,
      padding,
      firstRadius,
      ringGap,
      maxRadius,
      depth,
      rings,
    };
  }

  private maxGraphDepth(centerId: string, handoffs: ActiveMonitorCall[]): number {
    const outgoing = new Map<string, string[]>();

    for (const handoff of handoffs) {
      const fromId = this.graphId(handoff.from, true);
      const toId = this.graphId(handoff.to, true);
      const children = outgoing.get(fromId) || [];
      if (!children.includes(toId) && toId !== fromId) {
        children.push(toId);
        outgoing.set(fromId, children);
      }
    }

    const walk = (nodeId: string, seen: Set<string>): number => {
      if (seen.has(nodeId)) {
        return 0;
      }

      const children = (outgoing.get(nodeId) || []).filter((id) => id !== centerId);
      if (!children.length) {
        return 0;
      }

      const nextSeen = new Set(seen);
      nextSeen.add(nodeId);
      return 1 + Math.max(...children.map((childId) => walk(childId, nextSeen)));
    };

    const centeredDepth = walk(centerId, new Set());
    if (centeredDepth > 0) {
      return centeredDepth;
    }

    return Math.max(1, ...[...outgoing.keys()].map((nodeId) => walk(nodeId, new Set())));
  }

  private layoutGraphPositions(
    centerId: string,
    nodeMeta: Map<string, MonitorNodeMeta>,
    handoffs: ActiveMonitorCall[],
    layout: MonitorGraphLayout,
  ): Map<string, { x: number; y: number }> {
    const center = layout.center;
    const maxRadius = layout.maxRadius;
    const positions = new Map<string, { x: number; y: number }>([
      [centerId, { x: center, y: center }],
    ]);
    const outgoing = new Map<string, string[]>();

    for (const handoff of handoffs) {
      const fromId = this.graphId(handoff.from, true);
      const toId = this.graphId(handoff.to, true);
      const children = outgoing.get(fromId) || [];
      if (!children.includes(toId)) {
        children.push(toId);
        children.sort((a, b) =>
          (nodeMeta.get(a)?.name || a).localeCompare(nodeMeta.get(b)?.name || b),
        );
        outgoing.set(fromId, children);
      }
    }

    const placeChildren = (
      parentId: string,
      level: number,
      startAngle: number,
      endAngle: number,
    ) => {
      const children = (outgoing.get(parentId) || []).filter((id) => id !== centerId);
      if (!children.length) {
        return;
      }

      const span = endAngle - startAngle;
      children.forEach((id, index) => {
        if (positions.has(id)) {
          return;
        }

        const angle =
          children.length === 1
            ? startAngle + span / 2
            : startAngle + ((index + 0.5) * span) / children.length;
        const radius = Math.min(maxRadius, layout.firstRadius + level * layout.ringGap);
        positions.set(id, {
          x: center + Math.cos(angle) * radius,
          y: center + Math.sin(angle) * radius,
        });

        const childSpan = Math.min(Math.PI * 0.72, span / Math.max(children.length, 1));
        placeChildren(id, level + 1, angle - childSpan / 2, angle + childSpan / 2);
      });
    };

    placeChildren(centerId, 0, -Math.PI / 2, (Math.PI * 3) / 2);

    const unplaced = [...nodeMeta.entries()]
      .filter(([id]) => id !== centerId && !positions.has(id))
      .sort((a, b) => a[1].name.localeCompare(b[1].name));

    unplaced.forEach(([id], index) => {
      const angle = -Math.PI / 2 + (index * 2 * Math.PI) / Math.max(unplaced.length, 1);
      positions.set(id, {
        x: center + Math.cos(angle) * Math.max(layout.firstRadius, maxRadius * 0.86),
        y: center + Math.sin(angle) * Math.max(layout.firstRadius, maxRadius * 0.86),
      });
    });

    return positions;
  }

  private normalizeGraphStatus(status?: string): MonitorGraphStatus {
    switch ((status || '').toLowerCase()) {
      case 'queued':
        return 'queued';
      case 'error':
        return 'error';
      case 'cancelled':
      case 'canceled':
        return 'cancelled';
      case 'done':
      case 'completed':
        return 'done';
      case 'running':
      default:
        return 'running';
    }
  }

  private isTerminalStatus(status?: string): boolean {
    return ['done', 'completed', 'error', 'skipped', 'cancelled', 'canceled'].includes(
      (status || '').toLowerCase(),
    );
  }

  private mergeGraphStatus(
    current: MonitorGraphStatus,
    next: MonitorGraphStatus,
  ): MonitorGraphStatus {
    const priority: Record<MonitorGraphStatus, number> = {
      idle: 0,
      done: 1,
      cancelled: 1,
      queued: 2,
      running: 3,
      error: 4,
    };
    return priority[next] >= priority[current] ? next : current;
  }

  private createGraphNode(
    id: string,
    name: string,
    role: string,
    status: MonitorGraphStatus,
    x: number,
    y: number,
    isHub: boolean,
  ): MonitorGraphNode {
    return {
      id,
      name,
      role,
      status,
      x,
      y,
      isHub,
      shortName: this.shortAgentName(name),
    };
  }

  private scrollToBottom(force = false): void {
    // ใช้ setTimeout เพื่อรอให้ DOM อัปเดตก่อนแล้วค่อย scroll
    setTimeout(() => {
      try {
        const container = this.messagesContainer?.nativeElement;
        if (container && (force || this.chatPinnedToLatest)) {
          container.scrollTop = container.scrollHeight;
          this.chatPinnedToLatest = true;
        }
      } catch {}
    });
  }

  private scrollTimelineToLatest(force = false): void {
    setTimeout(() => {
      try {
        const container = this.timelineContainer?.nativeElement;
        if (container && (force || this.timelinePinnedToLatest)) {
          container.scrollTop = container.scrollHeight;
          this.timelinePinnedToLatest = true;
        }
      } catch {}
    }, 80);
  }

  private isTimelineNearBottom(container: HTMLElement): boolean {
    return this.isScrollNearBottom(container);
  }

  private isScrollNearBottom(container: HTMLElement): boolean {
    const distanceFromBottom =
      container.scrollHeight - container.scrollTop - container.clientHeight;
    return distanceFromBottom <= this.timelineAutoScrollThreshold;
  }

  private copyTextFallback(text: string): void {
    const textarea = document.createElement('textarea');
    textarea.value = text;
    textarea.setAttribute('readonly', 'true');
    textarea.style.position = 'fixed';
    textarea.style.left = '-9999px';
    document.body.appendChild(textarea);
    textarea.select();
    try {
      document.execCommand('copy');
    } finally {
      document.body.removeChild(textarea);
    }
  }

  private createEmptyAgentDraft(): CreateAgentRequest {
    return {
      name: '',
      url: 'http://127.0.0.1:8642',
      api_key: '',
      model: 'hermes-agent',
      role: 'general',
      description: '',
      capabilities: '',
      allowed_agent_ids: '',
      delegation_policy: 'auto',
      max_depth: this.defaultAgentLimits.max_depth,
      max_child_calls: this.defaultAgentLimits.max_child_calls,
      max_parallel_calls: this.defaultAgentLimits.max_parallel_calls,
      timeout_seconds: this.defaultAgentLimits.timeout_seconds,
      max_calls_per_minute: this.defaultAgentLimits.max_calls_per_minute,
      max_calls_per_day: this.defaultAgentLimits.max_calls_per_day,
      max_tokens_per_day: this.defaultAgentLimits.max_tokens_per_day,
      is_hub: false,
    };
  }

  private limitNumber(value: unknown, defaultValue: number): number {
    const parsed = Number(value);
    if (!Number.isFinite(parsed) || parsed <= 0) {
      return defaultValue;
    }
    return Math.trunc(parsed);
  }

  private resetAllowedCallees(rawAllowed: string): void {
    const options = this.allowedCalleeOptions();
    const allowed = this.parseCSVSet(rawAllowed);
    if (!rawAllowed.trim()) {
      this.allowedCalleeIds = new Set(options.map((agent) => agent.id));
      this.syncAllowedCalleeDraft();
      return;
    }

    const selected = new Set<string>();
    for (const agent of options) {
      if (
        allowed.has(agent.id.toLowerCase()) ||
        allowed.has(agent.name.toLowerCase()) ||
        allowed.has((agent.role || '').toLowerCase())
      ) {
        selected.add(agent.id);
      }
    }
    this.allowedCalleeIds = selected;
    this.syncAllowedCalleeDraft();
  }

  private parseCSVSet(value: string): Set<string> {
    return new Set(
      value
        .split(',')
        .map((item) => item.trim().toLowerCase())
        .filter(Boolean),
    );
  }

  private serializeAllowedCallees(): string {
    const options = this.allowedCalleeOptions();
    const selected = options.filter((agent) => this.allowedCalleeIds.has(agent.id));
    if (!options.length || selected.length === options.length) {
      return '';
    }
    if (selected.length === 0) {
      return '__none__';
    }
    return selected.map((agent) => agent.id).join(',');
  }

  private syncAllowedCalleeDraft(): void {
    this.agentDraft.allowed_agent_ids = this.serializeAllowedCallees();
  }

  private resolveGraphCenterName(): string {
    const events = this.store.orchestrationEvents();
    const selected = this.store.selectedAgent();
    const eventHub =
      events.find((event) => event.kind === 'planning' && event.from_agent)?.from_agent ||
      events.find((event) => event.kind === 'synthesis' && event.from_agent)?.from_agent ||
      events.find((event) => event.from_agent)?.from_agent;

    return selected?.name || eventHub || 'Parent';
  }

  private handoffKey(from: string, to: string, round?: number): string {
    return `${round || 0}:${this.graphId(from, true)}->${this.graphId(to, true)}`;
  }

  private graphId(name: string, normalizeHub = false): string {
    const source = normalizeHub ? this.normalizeGraphAgentName(name) : name;
    const normalized = source
      .trim()
      .toLowerCase()
      .replace(/[^\p{L}\p{N}]+/gu, '-')
      .replace(/^-|-$/g, '');
    return normalized || `agent-${this.hashString(name)}`;
  }

  private normalizeGraphAgentName(name: string): string {
    const cleanName = (name || '').trim();
    const normalized = cleanName.toLowerCase().replace(/\s+/g, ' ');
    if (
      normalized === 'hub' ||
      normalized === 'default hub' ||
      normalized === 'parent' ||
      normalized === 'hub main' ||
      normalized === 'hub-main' ||
      normalized === 'hub (main)'
    ) {
      return this.resolveGraphCenterName();
    }
    return cleanName;
  }

  private graphDisplayName(name: string, currentName?: string): string {
    if (!currentName) {
      return name;
    }
    if (currentName.length >= name.length) {
      return currentName;
    }
    return name;
  }

  private hashString(value: string): string {
    let hash = 0;
    for (let index = 0; index < value.length; index++) {
      hash = ((hash << 5) - hash + value.charCodeAt(index)) | 0;
    }
    return Math.abs(hash).toString(36);
  }

  private shortAgentName(name: string): string {
    const initials = name
      .split(/\s+/)
      .filter(Boolean)
      .map((part) => part[0])
      .join('')
      .slice(0, 2)
      .toUpperCase();
    return initials || '?';
  }
}
