package usecase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/domain/repository"
)

type ScheduledJobUseCase struct {
	repo         repository.ScheduledJobRepository
	chatUseCase  *ChatUseCase
	emailUseCase *EmailUseCase
	cfg          ScheduledJobConfig
	startOnce    sync.Once
}

type ScheduledJobConfig struct {
	DefaultTimezone string
	PollInterval    time.Duration
	DefaultMode     string
}

type ScheduledJobInput struct {
	Name              string   `json:"name"`
	Description       string   `json:"description,omitempty"`
	Prompt            string   `json:"prompt"`
	AgentID           string   `json:"agent_id,omitempty"`
	Mode              string   `json:"mode,omitempty"`
	ScheduleType      string   `json:"schedule_type,omitempty"`
	CronExpr          string   `json:"cron_expr,omitempty"`
	DailyTime         string   `json:"daily_time,omitempty"`
	IntervalSeconds   int      `json:"interval_seconds,omitempty"`
	Timezone          string   `json:"timezone,omitempty"`
	Enabled           *bool    `json:"enabled,omitempty"`
	DeliveryChannel   string   `json:"delivery_channel,omitempty"`
	EmailTo           []string `json:"email_to,omitempty"`
	EmailSubject      string   `json:"email_subject,omitempty"`
	MaxRuntimeSeconds int      `json:"max_runtime_seconds,omitempty"`
}

type ScheduledJobUpdateInput struct {
	Name              *string  `json:"name,omitempty"`
	Description       *string  `json:"description,omitempty"`
	Prompt            *string  `json:"prompt,omitempty"`
	AgentID           *string  `json:"agent_id,omitempty"`
	Mode              *string  `json:"mode,omitempty"`
	ScheduleType      *string  `json:"schedule_type,omitempty"`
	CronExpr          *string  `json:"cron_expr,omitempty"`
	DailyTime         *string  `json:"daily_time,omitempty"`
	IntervalSeconds   *int     `json:"interval_seconds,omitempty"`
	Timezone          *string  `json:"timezone,omitempty"`
	Enabled           *bool    `json:"enabled,omitempty"`
	DeliveryChannel   *string  `json:"delivery_channel,omitempty"`
	EmailTo           []string `json:"email_to,omitempty"`
	EmailSubject      *string  `json:"email_subject,omitempty"`
	MaxRuntimeSeconds *int     `json:"max_runtime_seconds,omitempty"`
}

type ScheduledJobView struct {
	entity.ScheduledJob
	EmailTo []string `json:"email_to"`
}

type ScheduledJobRunView struct {
	entity.ScheduledJobRun
	EmailTo []string `json:"email_to,omitempty"`
}

func NewScheduledJobUseCase(repo repository.ScheduledJobRepository, chatUseCase *ChatUseCase, emailUseCase *EmailUseCase, cfg ScheduledJobConfig) *ScheduledJobUseCase {
	if cfg.DefaultTimezone == "" {
		cfg.DefaultTimezone = "Asia/Bangkok"
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = 30 * time.Second
	}
	if cfg.DefaultMode == "" {
		cfg.DefaultMode = "auto"
	}
	return &ScheduledJobUseCase{
		repo:         repo,
		chatUseCase:  chatUseCase,
		emailUseCase: emailUseCase,
		cfg:          cfg,
	}
}

func (uc *ScheduledJobUseCase) Start(ctx context.Context) {
	if uc == nil || uc.repo == nil {
		return
	}
	uc.startOnce.Do(func() {
		if err := uc.repo.ResetOrphanedRunningJobs(time.Now()); err != nil {
			slog.Error("failed to reset orphaned scheduled jobs", "error", err)
		}
		go uc.schedulerLoop(ctx)
	})
}

func (uc *ScheduledJobUseCase) Create(ctx context.Context, input ScheduledJobInput) (*ScheduledJobView, error) {
	_ = ctx
	if uc == nil || uc.repo == nil {
		return nil, errors.New("scheduled job repository is not configured")
	}
	now := time.Now()
	job := &entity.ScheduledJob{
		ID:                uuid.New().String(),
		Name:              strings.TrimSpace(input.Name),
		Description:       strings.TrimSpace(input.Description),
		Prompt:            strings.TrimSpace(input.Prompt),
		AgentID:           strings.TrimSpace(input.AgentID),
		Mode:              normalizeScheduleMode(input.Mode, uc.cfg.DefaultMode),
		ScheduleType:      normalizeScheduleType(input.ScheduleType),
		CronExpr:          strings.TrimSpace(input.CronExpr),
		IntervalSeconds:   input.IntervalSeconds,
		Timezone:          nonEmptyString(strings.TrimSpace(input.Timezone), uc.cfg.DefaultTimezone),
		Enabled:           enabledValue(input.Enabled, true),
		DeliveryChannel:   normalizeDeliveryChannel(input.DeliveryChannel),
		EmailTo:           encodeEmailRecipients(input.EmailTo),
		EmailSubject:      strings.TrimSpace(input.EmailSubject),
		MaxRuntimeSeconds: normalizeMaxRuntime(input.MaxRuntimeSeconds),
		LastStatus:        "idle",
		CreatedAt:         now,
		UpdatedAt:         now,
	}
	if err := applyDailyTime(job, strings.TrimSpace(input.DailyTime)); err != nil {
		return nil, err
	}
	if err := validateScheduledJob(job); err != nil {
		return nil, err
	}
	if job.Enabled {
		next, err := nextScheduledTime(now, job.ScheduleType, job.CronExpr, job.IntervalSeconds, job.Timezone)
		if err != nil {
			return nil, err
		}
		job.NextRunAt = next
	}
	if err := uc.repo.CreateJob(job); err != nil {
		return nil, err
	}
	return scheduledJobView(job), nil
}

func (uc *ScheduledJobUseCase) Update(ctx context.Context, id string, input ScheduledJobUpdateInput) (*ScheduledJobView, error) {
	_ = ctx
	if uc == nil || uc.repo == nil {
		return nil, errors.New("scheduled job repository is not configured")
	}
	job, err := uc.repo.GetJob(id)
	if err != nil {
		return nil, err
	}
	if input.Name != nil {
		job.Name = strings.TrimSpace(*input.Name)
	}
	if input.Description != nil {
		job.Description = strings.TrimSpace(*input.Description)
	}
	if input.Prompt != nil {
		job.Prompt = strings.TrimSpace(*input.Prompt)
	}
	if input.AgentID != nil {
		job.AgentID = strings.TrimSpace(*input.AgentID)
	}
	if input.Mode != nil {
		job.Mode = normalizeScheduleMode(*input.Mode, uc.cfg.DefaultMode)
	}
	if input.ScheduleType != nil {
		job.ScheduleType = normalizeScheduleType(*input.ScheduleType)
	}
	if input.CronExpr != nil {
		job.CronExpr = strings.TrimSpace(*input.CronExpr)
	}
	if input.IntervalSeconds != nil {
		job.IntervalSeconds = *input.IntervalSeconds
	}
	if input.Timezone != nil {
		job.Timezone = nonEmptyString(strings.TrimSpace(*input.Timezone), uc.cfg.DefaultTimezone)
	}
	if input.Enabled != nil {
		job.Enabled = *input.Enabled
	}
	if input.DeliveryChannel != nil {
		job.DeliveryChannel = normalizeDeliveryChannel(*input.DeliveryChannel)
	}
	if input.EmailTo != nil {
		job.EmailTo = encodeEmailRecipients(input.EmailTo)
	}
	if input.EmailSubject != nil {
		job.EmailSubject = strings.TrimSpace(*input.EmailSubject)
	}
	if input.MaxRuntimeSeconds != nil {
		job.MaxRuntimeSeconds = normalizeMaxRuntime(*input.MaxRuntimeSeconds)
	}
	if input.DailyTime != nil {
		if err := applyDailyTime(job, strings.TrimSpace(*input.DailyTime)); err != nil {
			return nil, err
		}
	}
	if err := validateScheduledJob(job); err != nil {
		return nil, err
	}
	if job.Enabled && !job.IsRunning {
		next, err := nextScheduledTime(time.Now(), job.ScheduleType, job.CronExpr, job.IntervalSeconds, job.Timezone)
		if err != nil {
			return nil, err
		}
		job.NextRunAt = next
	} else if !job.Enabled {
		job.NextRunAt = nil
	}
	if err := uc.repo.UpdateJob(job); err != nil {
		return nil, err
	}
	return scheduledJobView(job), nil
}

func (uc *ScheduledJobUseCase) Delete(ctx context.Context, id string) error {
	_ = ctx
	if uc == nil || uc.repo == nil {
		return errors.New("scheduled job repository is not configured")
	}
	return uc.repo.DeleteJob(id)
}

func (uc *ScheduledJobUseCase) Get(ctx context.Context, id string) (*ScheduledJobView, error) {
	_ = ctx
	if uc == nil || uc.repo == nil {
		return nil, errors.New("scheduled job repository is not configured")
	}
	job, err := uc.repo.GetJob(id)
	if err != nil {
		return nil, err
	}
	return scheduledJobView(job), nil
}

func (uc *ScheduledJobUseCase) List(ctx context.Context) ([]ScheduledJobView, error) {
	_ = ctx
	if uc == nil || uc.repo == nil {
		return nil, errors.New("scheduled job repository is not configured")
	}
	jobs, err := uc.repo.ListJobs()
	if err != nil {
		return nil, err
	}
	views := make([]ScheduledJobView, 0, len(jobs))
	for i := range jobs {
		views = append(views, *scheduledJobView(&jobs[i]))
	}
	return views, nil
}

func (uc *ScheduledJobUseCase) ListRuns(ctx context.Context, jobID string, limit int) ([]ScheduledJobRunView, error) {
	_ = ctx
	if uc == nil || uc.repo == nil {
		return nil, errors.New("scheduled job repository is not configured")
	}
	runs, err := uc.repo.ListRuns(jobID, limit)
	if err != nil {
		return nil, err
	}
	views := make([]ScheduledJobRunView, 0, len(runs))
	for i := range runs {
		views = append(views, *scheduledJobRunView(&runs[i]))
	}
	return views, nil
}

func (uc *ScheduledJobUseCase) RunNow(ctx context.Context, id string) (*ScheduledJobRunView, error) {
	if uc == nil || uc.repo == nil {
		return nil, errors.New("scheduled job repository is not configured")
	}
	job, err := uc.repo.GetJob(id)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	claimed, err := uc.repo.ClaimJobNow(id, now)
	if err != nil {
		return nil, err
	}
	if !claimed {
		return nil, fmt.Errorf("scheduled job is already running")
	}
	job.IsRunning = true
	job.LastRunAt = &now
	job.LastStatus = "running"
	run, err := uc.executeClaimedJob(ctx, *job, "manual")
	if err != nil {
		_ = uc.repo.FinishJobRun(job.ID, "failed", err.Error(), "", "", time.Now())
		return nil, err
	}
	return scheduledJobRunView(run), nil
}

func (uc *ScheduledJobUseCase) schedulerLoop(ctx context.Context) {
	ticker := time.NewTicker(uc.cfg.PollInterval)
	defer ticker.Stop()
	uc.scanDueJobs(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			uc.scanDueJobs(ctx)
		}
	}
}

func (uc *ScheduledJobUseCase) scanDueJobs(ctx context.Context) {
	now := time.Now()
	jobs, err := uc.repo.ListDueJobs(now, 10)
	if err != nil {
		slog.Error("failed to list due scheduled jobs", "error", err)
		return
	}
	for i := range jobs {
		job := jobs[i]
		next, err := nextScheduledTime(now, job.ScheduleType, job.CronExpr, job.IntervalSeconds, job.Timezone)
		if err != nil {
			slog.Error("failed to compute next scheduled run", "job_id", job.ID, "error", err)
			job.Enabled = false
			job.LastStatus = "failed"
			job.LastError = err.Error()
			job.NextRunAt = nil
			_ = uc.repo.UpdateJob(&job)
			continue
		}
		claimed, err := uc.repo.ClaimDueJob(job.ID, now, next)
		if err != nil {
			slog.Error("failed to claim due scheduled job", "job_id", job.ID, "error", err)
			continue
		}
		if !claimed {
			continue
		}
		job.IsRunning = true
		job.LastRunAt = &now
		job.NextRunAt = next
		job.LastStatus = "running"
		go func(item entity.ScheduledJob) {
			if _, err := uc.executeClaimedJob(context.Background(), item, "schedule"); err != nil {
				slog.Error("scheduled job execution failed", "job_id", item.ID, "error", err)
				_ = uc.repo.FinishJobRun(item.ID, "failed", err.Error(), "", "", time.Now())
			}
		}(job)
	}
}

func (uc *ScheduledJobUseCase) executeClaimedJob(ctx context.Context, scheduled entity.ScheduledJob, trigger string) (*entity.ScheduledJobRun, error) {
	if uc.chatUseCase == nil {
		return nil, errors.New("chat use case is not configured")
	}
	now := time.Now()
	run := &entity.ScheduledJobRun{
		ID:             uuid.New().String(),
		ScheduledJobID: scheduled.ID,
		Trigger:        trigger,
		Status:         "running",
		EmailTo:        scheduled.EmailTo,
		EmailSubject:   scheduled.EmailSubject,
		StartedAt:      &now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := uc.repo.CreateRun(run); err != nil {
		return nil, err
	}
	conversationAgentID := scheduled.AgentID
	if hubAgentID, err := uc.chatUseCase.ResolveHubAgentID(scheduled.AgentID); err == nil {
		conversationAgentID = hubAgentID
	}
	conversationID, err := uc.chatUseCase.EnsureConversationForAgent("", conversationAgentID, scheduleConversationTitle(scheduled.Name))
	if err != nil {
		uc.failRun(run, scheduled.ID, err.Error(), "", "", time.Now())
		return run, err
	}
	run.ConversationID = conversationID
	if err := uc.chatUseCase.SaveMessage(conversationID, "user", scheduled.Prompt); err != nil {
		slog.Warn("failed to save scheduled user message", "job_id", scheduled.ID, "error", err)
	}
	uc.chatUseCase.StartOrchestrationWorkers(1)
	orchestrationJob, err := uc.chatUseCase.EnqueueOrchestrationJobWithTimeout(conversationID, scheduled.AgentID, scheduled.Mode, []map[string]string{
		{"role": "user", "content": scheduled.Prompt},
	}, normalizeMaxRuntime(scheduled.MaxRuntimeSeconds))
	if err != nil {
		uc.failRun(run, scheduled.ID, err.Error(), conversationID, "", time.Now())
		return run, err
	}
	run.OrchestrationJobID = orchestrationJob.ID
	if err := uc.repo.UpdateRun(run); err != nil {
		return run, err
	}
	go uc.monitorOrchestrationRun(context.Background(), scheduled, run.ID, orchestrationJob.ID)
	return run, nil
}

func (uc *ScheduledJobUseCase) monitorOrchestrationRun(ctx context.Context, scheduled entity.ScheduledJob, runID string, orchestrationJobID string) {
	timeout := time.Duration(normalizeMaxRuntime(scheduled.MaxRuntimeSeconds)) * time.Second
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			now := time.Now()
			run, _ := uc.repo.GetRun(runID)
			if run != nil {
				uc.failRun(run, scheduled.ID, "scheduled job timed out", run.ConversationID, orchestrationJobID, now)
			}
			return
		case <-ticker.C:
			job, err := uc.chatUseCase.GetOrchestrationJob(orchestrationJobID)
			if err != nil {
				continue
			}
			switch job.Status {
			case "completed":
				uc.completeRun(ctx, scheduled, runID, job)
				return
			case "failed", "cancelled", "paused":
				now := time.Now()
				run, _ := uc.repo.GetRun(runID)
				if run != nil {
					message := strings.TrimSpace(job.LastError)
					if message == "" {
						message = "orchestration job " + job.Status
					}
					uc.failRun(run, scheduled.ID, message, job.ConversationID, job.ID, now)
				}
				return
			}
		}
	}
}

func (uc *ScheduledJobUseCase) completeRun(ctx context.Context, scheduled entity.ScheduledJob, runID string, orchestrationJob *entity.OrchestrationJob) {
	run, err := uc.repo.GetRun(runID)
	if err != nil {
		return
	}
	now := time.Now()
	run.Result = orchestrationJob.Result
	run.ConversationID = orchestrationJob.ConversationID
	run.OrchestrationJobID = orchestrationJob.ID
	run.LastError = ""
	run.CompletedAt = &now
	run.Status = "completed"
	finalStatus := "completed"
	if scheduled.DeliveryChannel == "email" {
		if uc.emailUseCase == nil {
			uc.failRun(run, scheduled.ID, "email sender is not configured", orchestrationJob.ConversationID, orchestrationJob.ID, now)
			return
		}
		to := decodeEmailRecipients(scheduled.EmailTo)
		if len(to) == 0 {
			uc.failRun(run, scheduled.ID, "email_to is required for email delivery", orchestrationJob.ConversationID, orchestrationJob.ID, now)
			return
		}
		subject := scheduled.EmailSubject
		if strings.TrimSpace(subject) == "" {
			subject = "[Hermes] " + scheduled.Name
		}
		_, err := uc.emailUseCase.SendEmail(ctx, SendEmailInput{
			To:       to,
			Subject:  subject,
			TextBody: scheduledEmailBody(scheduled, orchestrationJob.Result, orchestrationJob.ID, orchestrationJob.ConversationID, uc.publicBaseURL()),
		})
		if err != nil {
			uc.failRun(run, scheduled.ID, err.Error(), orchestrationJob.ConversationID, orchestrationJob.ID, now)
			return
		}
		run.EmailSubject = subject
		run.EmailSentAt = &now
		run.Status = "sent"
		finalStatus = "sent"
	}
	if err := uc.repo.UpdateRun(run); err != nil {
		slog.Error("failed to update scheduled run", "run_id", run.ID, "error", err)
	}
	if err := uc.repo.FinishJobRun(scheduled.ID, finalStatus, "", orchestrationJob.ConversationID, orchestrationJob.ID, now); err != nil {
		slog.Error("failed to finish scheduled job", "job_id", scheduled.ID, "error", err)
	}
}

func (uc *ScheduledJobUseCase) failRun(run *entity.ScheduledJobRun, scheduledJobID string, message string, conversationID string, orchestrationJobID string, now time.Time) {
	run.Status = "failed"
	run.LastError = message
	run.ConversationID = conversationID
	run.OrchestrationJobID = orchestrationJobID
	run.CompletedAt = &now
	if err := uc.repo.UpdateRun(run); err != nil {
		slog.Error("failed to update failed scheduled run", "run_id", run.ID, "error", err)
	}
	if err := uc.repo.FinishJobRun(scheduledJobID, "failed", message, conversationID, orchestrationJobID, now); err != nil {
		slog.Error("failed to mark scheduled job failed", "job_id", scheduledJobID, "error", err)
	}
}

func validateScheduledJob(job *entity.ScheduledJob) error {
	if strings.TrimSpace(job.Name) == "" {
		return errors.New("name is required")
	}
	if strings.TrimSpace(job.Prompt) == "" {
		return errors.New("prompt is required")
	}
	if job.ScheduleType == "cron" {
		if _, err := parseCronSchedule(job.CronExpr); err != nil {
			return err
		}
	}
	if job.ScheduleType == "interval" && job.IntervalSeconds <= 0 {
		return errors.New("interval_seconds must be greater than 0")
	}
	if job.DeliveryChannel == "email" && len(decodeEmailRecipients(job.EmailTo)) == 0 {
		return errors.New("email_to is required when delivery_channel is email")
	}
	return nil
}

func applyDailyTime(job *entity.ScheduledJob, dailyTime string) error {
	if dailyTime == "" {
		return nil
	}
	parts := strings.Split(dailyTime, ":")
	if len(parts) != 2 {
		return errors.New("daily_time must be HH:MM")
	}
	hour := strings.TrimSpace(parts[0])
	minute := strings.TrimSpace(parts[1])
	if len(hour) == 1 {
		hour = "0" + hour
	}
	if len(minute) == 1 {
		minute = "0" + minute
	}
	parsed, err := time.Parse("15:04", hour+":"+minute)
	if err != nil {
		return errors.New("daily_time must be HH:MM")
	}
	job.ScheduleType = "cron"
	job.CronExpr = fmt.Sprintf("%d %d * * *", parsed.Minute(), parsed.Hour())
	return nil
}

func normalizeScheduleMode(mode string, fallback string) string {
	mode = strings.ToLower(strings.TrimSpace(mode))
	switch mode {
	case "parallel", "pipeline", "debate", "voting", "auto":
		return mode
	case "":
		return nonEmptyString(fallback, "auto")
	default:
		return "auto"
	}
}

func normalizeScheduleType(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "interval":
		return "interval"
	default:
		return "cron"
	}
}

func normalizeDeliveryChannel(value string) string {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "none", "email":
		return strings.ToLower(strings.TrimSpace(value))
	case "":
		return "email"
	default:
		return "email"
	}
}

func enabledValue(value *bool, fallback bool) bool {
	if value == nil {
		return fallback
	}
	return *value
}

func normalizeMaxRuntime(seconds int) int {
	if seconds <= 0 {
		return 1800
	}
	if seconds < 30 {
		return 30
	}
	if seconds > 21600 {
		return 21600
	}
	return seconds
}

func encodeEmailRecipients(values []string) string {
	values = cleanStringSlice(values)
	data, err := json.Marshal(values)
	if err != nil {
		return "[]"
	}
	return string(data)
}

func decodeEmailRecipients(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	var values []string
	if err := json.Unmarshal([]byte(raw), &values); err == nil {
		return cleanStringSlice(values)
	}
	return cleanStringSlice(strings.Split(raw, ","))
}

func scheduledJobView(job *entity.ScheduledJob) *ScheduledJobView {
	if job == nil {
		return nil
	}
	return &ScheduledJobView{
		ScheduledJob: *job,
		EmailTo:      decodeEmailRecipients(job.EmailTo),
	}
}

func scheduledJobRunView(run *entity.ScheduledJobRun) *ScheduledJobRunView {
	if run == nil {
		return nil
	}
	return &ScheduledJobRunView{
		ScheduledJobRun: *run,
		EmailTo:         decodeEmailRecipients(run.EmailTo),
	}
}

func scheduleConversationTitle(name string) string {
	name = strings.TrimSpace(name)
	if name == "" {
		return "Scheduled Job"
	}
	return "Scheduled: " + name
}

func (uc *ScheduledJobUseCase) publicBaseURL() string {
	if uc == nil || uc.chatUseCase == nil || uc.chatUseCase.artifactUseCase == nil {
		return ""
	}
	return uc.chatUseCase.artifactUseCase.PublicBaseURL()
}

func scheduledEmailBody(job entity.ScheduledJob, result string, orchestrationJobID string, conversationID string, publicBaseURL string) string {
	var builder strings.Builder
	builder.WriteString(job.Name)
	builder.WriteString("\n\n")
	builder.WriteString(rewriteArtifactDownloadLinks(strings.TrimSpace(result), publicBaseURL))
	builder.WriteString("\n\n---\n")
	builder.WriteString("Hermes scheduled job\n")
	builder.WriteString("Schedule ID: ")
	builder.WriteString(job.ID)
	builder.WriteString("\nOrchestration job ID: ")
	builder.WriteString(orchestrationJobID)
	builder.WriteString("\nConversation ID: ")
	builder.WriteString(conversationID)
	builder.WriteString("\n")
	return builder.String()
}

var artifactDownloadLinkPattern = regexp.MustCompile(`(?i)(https?://[^\s)\]>"']+)?(/api/artifacts/[^/?#\s)\]>"']+/download)([?#][^\s)\]>"']*)?`)

func rewriteArtifactDownloadLinks(text string, publicBaseURL string) string {
	base := strings.TrimRight(strings.TrimSpace(publicBaseURL), "/")
	if strings.TrimSpace(text) == "" || base == "" {
		return text
	}
	return artifactDownloadLinkPattern.ReplaceAllStringFunc(text, func(match string) string {
		parts := artifactDownloadLinkPattern.FindStringSubmatch(match)
		if len(parts) < 4 {
			return match
		}
		return base + parts[2] + parts[3]
	})
}
