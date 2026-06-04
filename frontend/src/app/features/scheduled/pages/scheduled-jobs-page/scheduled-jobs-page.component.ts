import { CommonModule } from '@angular/common';
import { AfterViewInit, ChangeDetectorRef, Component, HostListener, OnDestroy, OnInit } from '@angular/core';
import { FormsModule } from '@angular/forms';
import { NavigationEnd, Router, RouterLink } from '@angular/router';
import { ButtonModule } from 'primeng/button';
import { TextareaModule } from 'primeng/textarea';
import { filter, firstValueFrom, Subscription } from 'rxjs';

import { AgentService } from '../../../chat/services/agent.service';
import { ScheduledJobService } from '../../services/scheduled-job.service';
import { Agent } from '../../../../shared/models/agent.model';
import { ScheduledJob, ScheduledJobPayload, ScheduledJobRun } from '../../../../shared/models/scheduled-job.model';

type SchedulePreset = 'daily' | 'cron' | 'interval';

interface ScheduledJobForm {
  name: string;
  description: string;
  prompt: string;
  agent_id: string;
  mode: string;
  preset: SchedulePreset;
  daily_time: string;
  cron_expr: string;
  interval_seconds: number;
  timezone: string;
  enabled: boolean;
  delivery_channel: string;
  email_to: string;
  email_subject: string;
  max_runtime_seconds: number;
}

@Component({
  selector: 'app-scheduled-jobs-page',
  standalone: true,
  imports: [CommonModule, FormsModule, RouterLink, ButtonModule, TextareaModule],
  templateUrl: './scheduled-jobs-page.component.html',
  styleUrl: './scheduled-jobs-page.component.scss',
})
export class ScheduledJobsPageComponent implements OnInit, AfterViewInit, OnDestroy {
  jobs: ScheduledJob[] = [];
  runs: ScheduledJobRun[] = [];
  agents: Agent[] = [];
  selectedJobId: string | null = null;
  editingJobId: string | null = null;
  isEditorOpen = false;
  isLoading = false;
  isSaving = false;
  isRunningId: string | null = null;
  errorMessage = '';
  infoMessage = '';
  private isRefreshing = false;
  private pendingRefresh = false;
  private isDestroyed = false;
  private refreshTimer: ReturnType<typeof setInterval> | null = null;
  private entryRefreshTimers: ReturnType<typeof setTimeout>[] = [];
  private routeSubscription = new Subscription();

  form: ScheduledJobForm = this.createEmptyForm();

  readonly modes = ['auto', 'parallel', 'pipeline', 'debate', 'voting'];
  readonly presets: { value: SchedulePreset; label: string }[] = [
    { value: 'daily', label: 'Daily' },
    { value: 'cron', label: 'Cron' },
    { value: 'interval', label: 'Interval' },
  ];

  constructor(
    private scheduledJobService: ScheduledJobService,
    private agentService: AgentService,
    private router: Router,
    private cdr: ChangeDetectorRef
  ) {
    this.hydrateFromCache();
  }

  ngOnInit(): void {
    void this.loadAll();
    this.scheduleEntryRefresh();
    this.routeSubscription = this.router.events
      .pipe(filter((event): event is NavigationEnd => event instanceof NavigationEnd))
      .subscribe((event) => {
        if (event.urlAfterRedirects.startsWith('/scheduled')) {
          this.scheduleEntryRefresh();
        }
      });
    this.refreshTimer = setInterval(() => {
      if (!document.hidden && !this.isSaving) {
        this.loadAll({ silent: true });
      }
    }, 15000);
  }

  ngAfterViewInit(): void {
    this.scheduleEntryRefresh();
  }

  ngOnDestroy(): void {
    this.isDestroyed = true;
    this.routeSubscription.unsubscribe();
    if (this.refreshTimer) {
      clearInterval(this.refreshTimer);
    }
    this.clearEntryRefreshTimers();
  }

  @HostListener('window:focus')
  onWindowFocus(): void {
    this.loadAll({ silent: true });
  }

  @HostListener('document:visibilitychange')
  onVisibilityChange(): void {
    if (!document.hidden) {
      this.loadAll({ silent: true });
    }
  }

  async loadAll(options: { silent?: boolean } = {}): Promise<void> {
    if (this.isRefreshing) {
      this.pendingRefresh = true;
      return;
    }
    this.isRefreshing = true;
    if (!options.silent) {
      this.isLoading = true;
      this.errorMessage = '';
    }
    try {
      const jobs = await this.scheduledJobService.list();
      this.jobs = jobs;
      const selected = this.selectedJobId
        ? this.jobs.find((job) => job.id === this.selectedJobId)
        : undefined;
      if (selected) {
        await this.loadRuns(selected.id);
      } else if (this.jobs.length > 0) {
        await this.selectJob(this.jobs[0]);
      } else {
        this.selectedJobId = null;
        this.runs = [];
      }
      await this.loadAgents(options.silent);
    } catch (error: any) {
      if (!options.silent) {
        this.errorMessage = error?.message || 'Failed to load scheduled jobs';
      }
    } finally {
      this.isRefreshing = false;
      if (this.pendingRefresh) {
        this.pendingRefresh = false;
        window.setTimeout(() => this.loadAll({ silent: true }), 0);
      }
      if (!options.silent) {
        this.isLoading = false;
      }
      this.flushView();
    }
  }

  private scheduleEntryRefresh(): void {
    this.clearEntryRefreshTimers();
    [0, 200, 900, 2000].forEach((delay) => {
      const timer = window.setTimeout(() => {
        if (!document.hidden) {
          this.loadAll({ silent: delay > 0 });
        }
      }, delay);
      this.entryRefreshTimers.push(timer);
    });
  }

  private clearEntryRefreshTimers(): void {
    this.entryRefreshTimers.forEach((timer) => clearTimeout(timer));
    this.entryRefreshTimers = [];
  }

  private async loadAgents(silent?: boolean): Promise<void> {
    try {
      this.agents = (await firstValueFrom(this.agentService.getAgents())) || [];
    } catch (error: any) {
      if (!silent && this.agents.length === 0) {
        this.errorMessage = error?.message || 'Failed to load agents';
      }
    }
  }

  private hydrateFromCache(): void {
    const cachedJobs = this.scheduledJobService.getCachedJobs();
    if (cachedJobs.length === 0) {
      return;
    }
    this.jobs = cachedJobs;
    const selected = this.selectedJobId
      ? cachedJobs.find((job) => job.id === this.selectedJobId)
      : cachedJobs[0];
    if (!selected) {
      return;
    }
    this.selectedJobId = selected.id;
    this.runs = this.scheduledJobService.getCachedRuns(selected.id);
  }

  async saveJob(): Promise<void> {
    this.isSaving = true;
    this.errorMessage = '';
    this.infoMessage = '';
    try {
      const payload = this.buildPayload();
      const job = this.editingJobId
        ? await this.scheduledJobService.update(this.editingJobId, payload)
        : await this.scheduledJobService.create(payload);
      this.infoMessage = this.editingJobId ? 'Scheduled job updated' : 'Scheduled job created';
      this.editingJobId = null;
      this.isEditorOpen = false;
      this.form = this.createEmptyForm();
      await this.loadAll();
      await this.selectJob(job);
    } catch (error: any) {
      this.errorMessage = error?.message || 'Failed to save scheduled job';
    } finally {
      this.isSaving = false;
    }
  }

  editJob(job: ScheduledJob): void {
    this.editingJobId = job.id;
    this.isEditorOpen = true;
    this.selectedJobId = job.id;
    this.form = {
      name: job.name || '',
      description: job.description || '',
      prompt: job.prompt || '',
      agent_id: job.agent_id || '',
      mode: job.mode || 'auto',
      preset: job.schedule_type === 'interval' ? 'interval' : 'cron',
      daily_time: this.dailyTimeFromCron(job.cron_expr || ''),
      cron_expr: job.cron_expr || '0 8 * * *',
      interval_seconds: job.interval_seconds || 3600,
      timezone: job.timezone || 'Asia/Bangkok',
      enabled: job.enabled,
      delivery_channel: job.delivery_channel || 'email',
      email_to: (job.email_to || []).join(', '),
      email_subject: job.email_subject || '',
      max_runtime_seconds: job.max_runtime_seconds || 1800,
    };
    if (this.form.daily_time) {
      this.form.preset = 'daily';
    }
    this.loadRuns(job.id);
  }

  openNewJob(): void {
    this.editingJobId = null;
    this.form = this.createEmptyForm();
    this.errorMessage = '';
    this.infoMessage = '';
    this.isEditorOpen = true;
  }

  resetForm(): void {
    this.editingJobId = null;
    this.isEditorOpen = false;
    this.form = this.createEmptyForm();
    this.errorMessage = '';
    this.infoMessage = '';
  }

  async toggleEnabled(job: ScheduledJob): Promise<void> {
    this.errorMessage = '';
    try {
      await this.scheduledJobService.update(job.id, { enabled: !job.enabled });
      await this.loadAll();
    } catch (error: any) {
      this.errorMessage = error?.message || 'Failed to update scheduled job';
    }
  }

  async runNow(job: ScheduledJob): Promise<void> {
    this.isRunningId = job.id;
    this.errorMessage = '';
    this.infoMessage = '';
    try {
      await this.scheduledJobService.runNow(job.id);
      this.infoMessage = 'Run queued';
      await this.loadAll();
      await this.loadRuns(job.id);
    } catch (error: any) {
      this.errorMessage = error?.message || 'Failed to run scheduled job';
    } finally {
      this.isRunningId = null;
    }
  }

  async deleteJob(job: ScheduledJob): Promise<void> {
    if (!confirm(`Delete "${job.name}"?`)) {
      return;
    }
    this.errorMessage = '';
    try {
      await this.scheduledJobService.delete(job.id);
      if (this.selectedJobId === job.id) {
        this.selectedJobId = null;
        this.runs = [];
      }
      await this.loadAll();
    } catch (error: any) {
      this.errorMessage = error?.message || 'Failed to delete scheduled job';
    }
  }

  async selectJob(job: ScheduledJob): Promise<void> {
    this.selectedJobId = job.id;
    await this.loadRuns(job.id);
  }

  formatDate(value?: string): string {
    if (!value) {
      return '-';
    }
    return new Intl.DateTimeFormat('th-TH', {
      dateStyle: 'medium',
      timeStyle: 'short',
    }).format(new Date(value));
  }

  selectedJob(): ScheduledJob | undefined {
    return this.jobs.find((job) => job.id === this.selectedJobId);
  }

  private async loadRuns(jobId: string): Promise<void> {
    try {
      this.runs = await this.scheduledJobService.runs(jobId, 20);
    } catch (error) {
      this.runs = [];
    } finally {
      this.flushView();
    }
  }

  private flushView(): void {
    if (!this.isDestroyed) {
      this.cdr.detectChanges();
    }
  }

  private buildPayload(): ScheduledJobPayload {
    const emailTo = this.form.email_to
      .split(',')
      .map((item) => item.trim())
      .filter(Boolean);
    const payload: ScheduledJobPayload = {
      name: this.form.name.trim(),
      description: this.form.description.trim(),
      prompt: this.form.prompt.trim(),
      agent_id: this.form.agent_id || undefined,
      mode: this.form.mode,
      timezone: this.form.timezone.trim() || 'Asia/Bangkok',
      enabled: this.form.enabled,
      delivery_channel: this.form.delivery_channel,
      email_to: emailTo,
      email_subject: this.form.email_subject.trim(),
      max_runtime_seconds: this.form.max_runtime_seconds,
    };
    if (this.form.preset === 'daily') {
      payload.schedule_type = 'cron';
      payload.daily_time = this.form.daily_time || '08:00';
    } else if (this.form.preset === 'interval') {
      payload.schedule_type = 'interval';
      payload.interval_seconds = Number(this.form.interval_seconds) || 3600;
    } else {
      payload.schedule_type = 'cron';
      payload.cron_expr = this.form.cron_expr.trim() || '0 8 * * *';
    }
    return payload;
  }

  private createEmptyForm(): ScheduledJobForm {
    return {
      name: 'Daily news digest',
      description: '',
      prompt: 'ทุกเช้า 8 โมง หาข่าว AI จากเว็บและ X/Twitter 5 ข่าว สรุปภาษาไทยแบบสั้น กระชับ พร้อมลิงก์แหล่งที่มา',
      agent_id: '',
      mode: 'auto',
      preset: 'daily',
      daily_time: '08:00',
      cron_expr: '0 8 * * *',
      interval_seconds: 3600,
      timezone: 'Asia/Bangkok',
      enabled: true,
      delivery_channel: 'email',
      email_to: '',
      email_subject: 'Hermes daily news digest',
      max_runtime_seconds: 1800,
    };
  }

  private dailyTimeFromCron(expr: string): string {
    const fields = expr.trim().split(/\s+/);
    if (fields.length !== 5 || fields[2] !== '*' || fields[3] !== '*' || fields[4] !== '*') {
      return '';
    }
    const minute = Number(fields[0]);
    const hour = Number(fields[1]);
    if (!Number.isInteger(minute) || !Number.isInteger(hour)) {
      return '';
    }
    return `${String(hour).padStart(2, '0')}:${String(minute).padStart(2, '0')}`;
  }
}
