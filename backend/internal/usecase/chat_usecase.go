package usecase

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	adapterRepo "hermes-backend/internal/adapter/repository"
	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/domain/repository"
	"hermes-backend/internal/domain/service"

	"github.com/google/uuid"
)

// ChatUseCase handles the business logic for chat operations.
type ChatUseCase struct {
	aiService         service.AIService
	convRepo          repository.ConversationRepository
	agentRepo         repository.AgentRepository
	taskRepo          repository.TaskRepository
	orchestrationRepo repository.OrchestrationRepository
	artifactUseCase   *ArtifactUseCase
	jobQueue          chan string
	workerOnce        sync.Once
	queuedJobIDs      sync.Map
	activeJobCancels  sync.Map
}

type orchestrationJobRequest struct {
	AgentID        string              `json:"agent_id"`
	Mode           string              `json:"mode"`
	Messages       []map[string]string `json:"messages"`
	TimeoutSeconds int                 `json:"timeout_seconds,omitempty"`
}

type OrchestrationReplay struct {
	ConversationID string                    `json:"conversation_id"`
	Jobs           []entity.OrchestrationJob `json:"jobs"`
	Tasks          []entity.Task             `json:"tasks"`
	Artifacts      []entity.Artifact         `json:"artifacts,omitempty"`
}

type OrchestrationMetrics struct {
	GeneratedAt          time.Time                 `json:"generated_at"`
	JobStatusCounts      map[string]int64          `json:"job_status_counts"`
	AgentUsage           []entity.AgentUsage       `json:"agent_usage"`
	RecentJobs           []entity.OrchestrationJob `json:"recent_jobs"`
	QueueDepth           int                       `json:"queue_depth"`
	TotalJobs            int64                     `json:"total_jobs"`
	ActiveJobs           int64                     `json:"active_jobs"`
	CompletedJobs        int64                     `json:"completed_jobs"`
	FailedJobs           int64                     `json:"failed_jobs"`
	SuccessRate          float64                   `json:"success_rate"`
	AverageDurationMS    int64                     `json:"average_duration_ms"`
	TotalCallsToday      int                       `json:"total_calls_today"`
	TotalInputTokensDay  int                       `json:"total_input_tokens_day"`
	TotalOutputTokensDay int                       `json:"total_output_tokens_day"`
}

var (
	errOrchestrationCancelled = errors.New("orchestration job cancelled")
	errOrchestrationPaused    = errors.New("orchestration job paused")
)

const (
	orchestrationJobTimeout    = 15 * time.Minute
	minOrchestrationJobTimeout = 30 * time.Second
	maxOrchestrationJobTimeout = 6 * time.Hour
)

// NewChatUseCase creates a new ChatUseCase.
func NewChatUseCase(aiService service.AIService, convRepo repository.ConversationRepository, agentRepo repository.AgentRepository, taskRepo repository.TaskRepository, orchestrationRepos ...repository.OrchestrationRepository) *ChatUseCase {
	uc := &ChatUseCase{
		aiService: aiService,
		convRepo:  convRepo,
		agentRepo: agentRepo,
		taskRepo:  taskRepo,
		jobQueue:  make(chan string, 128),
	}
	if len(orchestrationRepos) > 0 {
		uc.orchestrationRepo = orchestrationRepos[0]
	}
	return uc
}

func (uc *ChatUseCase) SetArtifactUseCase(artifactUseCase *ArtifactUseCase) {
	uc.artifactUseCase = artifactUseCase
}

// SendMessage sends a chat message and returns the full AI response.
func (uc *ChatUseCase) SendMessage(agentID string, messages []map[string]string) (string, error) {
	return uc.SendMessageContext(context.Background(), agentID, messages)
}

func (uc *ChatUseCase) SendMessageContext(ctx context.Context, agentID string, messages []map[string]string) (string, error) {
	aiService, err := uc.GetAgentService(agentID)
	if err != nil {
		return "", err
	}
	return aiService.SendMessageContext(ctx, messages)
}

// StreamMessage sends a chat message and returns a streaming reader.
func (uc *ChatUseCase) StreamMessage(agentID string, messages []map[string]string) (io.ReadCloser, error) {
	return uc.StreamMessageContext(context.Background(), agentID, messages)
}

func (uc *ChatUseCase) StreamMessageContext(ctx context.Context, agentID string, messages []map[string]string) (io.ReadCloser, error) {
	aiService, err := uc.GetAgentService(agentID)
	if err != nil {
		return nil, err
	}
	return aiService.StreamMessageContext(ctx, messages)
}

// GetAgentService returns an AIService for a specific agent.
func (uc *ChatUseCase) GetAgentService(agentID string) (service.AIService, error) {
	if agentID == "" {
		return uc.aiService, nil // Return default from .env
	}

	agent, err := uc.agentRepo.GetAgentByID(agentID)
	if err != nil {
		return nil, fmt.Errorf("agent not found: %w", err)
	}

	// Create a new HermesRepository on the fly for this specific agent
	return adapterRepo.NewHermesRepository(agent.URL, agent.APIKey, agent.Model), nil
}

// ResolveHubAgentID returns the selected orchestration parent.
func (uc *ChatUseCase) ResolveHubAgentID(agentID string) (string, error) {
	hub, _, err := uc.resolveHub(agentID)
	if err != nil {
		return "", err
	}
	if hub == nil {
		return agentID, nil
	}
	return hub.ID, nil
}

// EnsureConversation checks if a conversation exists, or creates one if not.
// Returns the conversation ID.
func (uc *ChatUseCase) EnsureConversation(id string, agentID string, title string) (string, error) {
	if id == "" {
		return uc.createConversation(agentID, title)
	}

	return id, nil
}

func (uc *ChatUseCase) EnsureConversationForAgent(id string, agentID string, title string) (string, error) {
	if id == "" {
		return uc.createConversation(agentID, title)
	}

	conv, err := uc.convRepo.GetConversationByID(id)
	if err != nil {
		return uc.createConversation(agentID, title)
	}

	if conv.AgentID != agentID {
		return uc.createConversation(agentID, title)
	}

	return id, nil
}

func (uc *ChatUseCase) createConversation(agentID string, title string) (string, error) {
	id := uuid.New().String()
	conv := &entity.Conversation{
		ID:        id,
		AgentID:   agentID,
		Title:     title,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}
	if err := uc.convRepo.CreateConversation(conv); err != nil {
		return "", err
	}
	return id, nil
}

// SaveMessage saves a message to the database.
func (uc *ChatUseCase) SaveMessage(conversationID, role, content string) error {
	msg := &entity.Message{
		ID:             uuid.New().String(),
		ConversationID: conversationID,
		Role:           role,
		Content:        content,
		CreatedAt:      time.Now(),
	}
	return uc.convRepo.CreateMessage(msg)
}

func (uc *ChatUseCase) StartOrchestrationWorkers(count int) {
	if uc.orchestrationRepo == nil {
		return
	}
	if count <= 0 {
		count = 1
	}
	uc.workerOnce.Do(func() {
		for i := 0; i < count; i++ {
			go uc.orchestrationWorker()
		}
		go uc.orchestrationPoller()
	})
}

func (uc *ChatUseCase) RecoverQueuedOrchestrationJobs() error {
	if uc.orchestrationRepo == nil {
		return nil
	}
	jobs, err := uc.orchestrationRepo.ListJobsByStatus("queued", "running", "cancelling", "pausing")
	if err != nil {
		return err
	}
	for i := range jobs {
		job := jobs[i]
		if job.Status == "running" {
			job.Status = "queued"
			job.LastError = "Recovered after backend restart; retrying from saved request snapshot."
			if err := uc.orchestrationRepo.UpdateJob(&job); err != nil {
				return err
			}
		} else if job.Status == "cancelling" {
			now := time.Now()
			job.Status = "cancelled"
			job.LastError = "Cancelled during backend restart recovery."
			job.CompletedAt = &now
			if err := uc.orchestrationRepo.UpdateJob(&job); err != nil {
				return err
			}
			continue
		} else if job.Status == "pausing" {
			job.Status = "paused"
			job.LastError = "Paused during backend restart recovery."
			if err := uc.orchestrationRepo.UpdateJob(&job); err != nil {
				return err
			}
			continue
		}
		uc.enqueueJobID(job.ID)
	}
	return nil
}

func (uc *ChatUseCase) EnqueueOrchestrationJob(conversationID string, agentID string, mode string, messages []map[string]string) (*entity.OrchestrationJob, error) {
	return uc.EnqueueOrchestrationJobWithTimeout(conversationID, agentID, mode, messages, 0)
}

func (uc *ChatUseCase) EnqueueOrchestrationJobWithTimeout(conversationID string, agentID string, mode string, messages []map[string]string, timeoutSeconds int) (*entity.OrchestrationJob, error) {
	if uc.orchestrationRepo == nil {
		return nil, fmt.Errorf("orchestration job repository is not configured")
	}
	requestJSON, err := marshalJobRequest(agentID, mode, messages, timeoutSeconds)
	if err != nil {
		return nil, err
	}
	now := time.Now()
	job := &entity.OrchestrationJob{
		ID:             uuid.New().String(),
		ConversationID: conversationID,
		AgentID:        agentID,
		Mode:           string(normalizeOrchestrationMode(mode)),
		Status:         "queued",
		MaxAttempts:    2,
		RequestJSON:    requestJSON,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := uc.orchestrationRepo.CreateJob(job); err != nil {
		return nil, err
	}
	uc.enqueueJobID(job.ID)
	return job, nil
}

func (uc *ChatUseCase) GetOrchestrationJob(id string) (*entity.OrchestrationJob, error) {
	if uc.orchestrationRepo == nil {
		return nil, fmt.Errorf("orchestration job repository is not configured")
	}
	return uc.orchestrationRepo.GetJobByID(id)
}

func (uc *ChatUseCase) GetOrchestrationJobsByConversation(conversationID string) ([]entity.OrchestrationJob, error) {
	if uc.orchestrationRepo == nil {
		return nil, fmt.Errorf("orchestration job repository is not configured")
	}
	return uc.orchestrationRepo.GetJobsByConversationID(conversationID)
}

func (uc *ChatUseCase) RetryOrchestrationJob(id string) (*entity.OrchestrationJob, error) {
	if uc.orchestrationRepo == nil {
		return nil, fmt.Errorf("orchestration job repository is not configured")
	}
	job, err := uc.orchestrationRepo.GetJobByID(id)
	if err != nil {
		return nil, err
	}
	if job.Status == "running" || job.Status == "cancelling" || job.Status == "pausing" {
		return job, fmt.Errorf("job is currently active")
	}
	job.Status = "queued"
	job.LastError = ""
	job.CompletedAt = nil
	job.StartedAt = nil
	job.Result = ""
	updated, err := uc.orchestrationRepo.UpdateJobIfStatus(job, "completed", "failed", "cancelled", "paused", "queued")
	if err != nil {
		return nil, err
	}
	if !updated {
		return uc.orchestrationRepo.GetJobByID(job.ID)
	}
	uc.enqueueJobID(job.ID)
	return job, nil
}

func (uc *ChatUseCase) CancelOrchestrationJob(id string) (*entity.OrchestrationJob, error) {
	job, err := uc.getMutableOrchestrationJob(id)
	if err != nil {
		return nil, err
	}

	now := time.Now()
	shouldCancelActive := false
	switch job.Status {
	case "completed", "failed", "cancelled":
		return job, nil
	case "cancelling":
		return job, nil
	case "running", "pausing":
		job.Status = "cancelling"
		job.LastError = "Cancellation requested by user."
		shouldCancelActive = true
		if updated, err := uc.orchestrationRepo.UpdateJobIfStatus(job, "running", "pausing"); err != nil {
			return nil, err
		} else if !updated {
			return uc.orchestrationRepo.GetJobByID(job.ID)
		}
	default:
		job.Status = "cancelled"
		job.LastError = "Cancelled by user."
		job.CompletedAt = &now
		if updated, err := uc.orchestrationRepo.UpdateJobIfStatus(job, "queued", "paused"); err != nil {
			return nil, err
		} else if !updated {
			return uc.orchestrationRepo.GetJobByID(job.ID)
		}
	}
	if shouldCancelActive {
		uc.cancelActiveJob(job.ID)
	}
	return job, nil
}

func (uc *ChatUseCase) PauseOrchestrationJob(id string) (*entity.OrchestrationJob, error) {
	job, err := uc.getMutableOrchestrationJob(id)
	if err != nil {
		return nil, err
	}

	shouldCancelActive := false
	switch job.Status {
	case "queued":
		job.Status = "paused"
		job.LastError = "Paused by user."
		if updated, err := uc.orchestrationRepo.UpdateJobIfStatus(job, "queued"); err != nil {
			return nil, err
		} else if !updated {
			return uc.orchestrationRepo.GetJobByID(job.ID)
		}
	case "running":
		job.Status = "pausing"
		job.LastError = "Pause requested by user."
		shouldCancelActive = true
		if updated, err := uc.orchestrationRepo.UpdateJobIfStatus(job, "running"); err != nil {
			return nil, err
		} else if !updated {
			return uc.orchestrationRepo.GetJobByID(job.ID)
		}
	case "paused", "pausing":
		return job, nil
	default:
		return job, fmt.Errorf("job cannot be paused from status %s", job.Status)
	}
	if shouldCancelActive {
		uc.cancelActiveJob(job.ID)
	}
	return job, nil
}

func (uc *ChatUseCase) ResumeOrchestrationJob(id string) (*entity.OrchestrationJob, error) {
	job, err := uc.getMutableOrchestrationJob(id)
	if err != nil {
		return nil, err
	}
	if job.Status == "pausing" {
		return job, fmt.Errorf("job is still pausing; try again after it reaches paused")
	}
	if job.Status != "paused" {
		return job, fmt.Errorf("job cannot be resumed from status %s", job.Status)
	}

	job.Status = "queued"
	job.LastError = ""
	job.CompletedAt = nil
	job.StartedAt = nil
	updated, err := uc.orchestrationRepo.UpdateJobIfStatus(job, "paused")
	if err != nil {
		return nil, err
	}
	if !updated {
		return uc.orchestrationRepo.GetJobByID(job.ID)
	}
	uc.enqueueJobID(job.ID)
	return job, nil
}

func (uc *ChatUseCase) GetOrchestrationMetrics() (*OrchestrationMetrics, error) {
	if uc.orchestrationRepo == nil {
		return nil, fmt.Errorf("orchestration job repository is not configured")
	}
	counts, err := uc.orchestrationRepo.CountJobsByStatus()
	if err != nil {
		return nil, err
	}
	recentJobs, err := uc.orchestrationRepo.ListRecentJobs(20)
	if err != nil {
		return nil, err
	}
	usage, err := uc.orchestrationRepo.ListAgentUsageByDay(time.Now().UTC().Format("2006-01-02"))
	if err != nil {
		return nil, err
	}
	totalJobs := int64(0)
	for _, count := range counts {
		totalJobs += count
	}
	completedJobs := counts["completed"]
	failedJobs := counts["failed"] + counts["cancelled"]
	activeJobs := counts["queued"] + counts["running"] + counts["pausing"] + counts["cancelling"]
	avgDuration := averageJobDurationMS(recentJobs)
	totalCalls, inputTokens, outputTokens := usageTotals(usage)
	successRate := 0.0
	finishedJobs := completedJobs + failedJobs
	if finishedJobs > 0 {
		successRate = float64(completedJobs) / float64(finishedJobs)
	}
	return &OrchestrationMetrics{
		GeneratedAt:          time.Now(),
		JobStatusCounts:      counts,
		AgentUsage:           usage,
		RecentJobs:           recentJobs,
		QueueDepth:           len(uc.jobQueue),
		TotalJobs:            totalJobs,
		ActiveJobs:           activeJobs,
		CompletedJobs:        completedJobs,
		FailedJobs:           failedJobs,
		SuccessRate:          successRate,
		AverageDurationMS:    avgDuration,
		TotalCallsToday:      totalCalls,
		TotalInputTokensDay:  inputTokens,
		TotalOutputTokensDay: outputTokens,
	}, nil
}

func (uc *ChatUseCase) getMutableOrchestrationJob(id string) (*entity.OrchestrationJob, error) {
	if uc.orchestrationRepo == nil {
		return nil, fmt.Errorf("orchestration job repository is not configured")
	}
	if id == "" {
		return nil, fmt.Errorf("job id is required")
	}
	return uc.orchestrationRepo.GetJobByID(id)
}

func (uc *ChatUseCase) registerActiveJobCancel(id string, cancel context.CancelFunc) {
	if id == "" || cancel == nil {
		return
	}
	uc.activeJobCancels.Store(id, cancel)
}

func (uc *ChatUseCase) unregisterActiveJobCancel(id string) {
	if id == "" {
		return
	}
	uc.activeJobCancels.Delete(id)
}

func (uc *ChatUseCase) cancelActiveJob(id string) {
	if value, ok := uc.activeJobCancels.Load(id); ok {
		if cancel, ok := value.(context.CancelFunc); ok {
			cancel()
		}
	}
}

func (uc *ChatUseCase) jobControlError(id string) error {
	if uc.orchestrationRepo == nil || id == "" {
		return nil
	}
	job, err := uc.orchestrationRepo.GetJobByID(id)
	if err != nil {
		return nil
	}
	switch job.Status {
	case "cancelling", "cancelled":
		return errOrchestrationCancelled
	case "pausing", "paused":
		return errOrchestrationPaused
	default:
		return nil
	}
}

func averageJobDurationMS(jobs []entity.OrchestrationJob) int64 {
	var total int64
	var count int64
	for _, job := range jobs {
		if job.StartedAt == nil || job.CompletedAt == nil {
			continue
		}
		duration := job.CompletedAt.Sub(*job.StartedAt).Milliseconds()
		if duration < 0 {
			continue
		}
		total += duration
		count++
	}
	if count == 0 {
		return 0
	}
	return total / count
}

func usageTotals(usages []entity.AgentUsage) (calls int, inputTokens int, outputTokens int) {
	for _, usage := range usages {
		calls += usage.CallsDay
		inputTokens += usage.InputTokensDay
		outputTokens += usage.OutputTokensDay
	}
	return calls, inputTokens, outputTokens
}

func (uc *ChatUseCase) GetOrchestrationReplay(conversationID string) (*OrchestrationReplay, error) {
	tasks, err := uc.taskRepo.GetTasksByConversationID(conversationID)
	if err != nil {
		return nil, err
	}
	jobs := []entity.OrchestrationJob{}
	if uc.orchestrationRepo != nil {
		jobs, err = uc.orchestrationRepo.GetJobsByConversationID(conversationID)
		if err != nil {
			return nil, err
		}
	}
	artifacts := []entity.Artifact{}
	if uc.artifactUseCase != nil {
		artifacts, err = uc.artifactUseCase.GetArtifactsByConversation(conversationID)
		if err != nil {
			return nil, err
		}
	}
	return &OrchestrationReplay{
		ConversationID: conversationID,
		Jobs:           jobs,
		Tasks:          tasks,
		Artifacts:      artifacts,
	}, nil
}

func (uc *ChatUseCase) enqueueJobID(id string) {
	if id == "" {
		return
	}
	if _, loaded := uc.queuedJobIDs.LoadOrStore(id, struct{}{}); loaded {
		return
	}
	select {
	case uc.jobQueue <- id:
	default:
		uc.queuedJobIDs.Delete(id)
		slog.Warn("orchestration queue is full; job will be picked up by poller", "job_id", id)
	}
}

func (uc *ChatUseCase) orchestrationWorker() {
	for id := range uc.jobQueue {
		uc.queuedJobIDs.Delete(id)
		if err := uc.processOrchestrationJob(id); err != nil {
			slog.Error("orchestration job failed", "job_id", id, "error", err)
		}
	}
}

func (uc *ChatUseCase) orchestrationPoller() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		if uc.orchestrationRepo == nil {
			continue
		}
		jobs, err := uc.orchestrationRepo.ListJobsByStatus("queued")
		if err != nil {
			slog.Error("failed to poll queued orchestration jobs", "error", err)
			continue
		}
		for i := range jobs {
			uc.enqueueJobID(jobs[i].ID)
		}
	}
}

func (uc *ChatUseCase) processOrchestrationJob(id string) error {
	job, claimed, err := uc.orchestrationRepo.ClaimQueuedJob(id)
	if err != nil {
		return err
	}
	if !claimed {
		return nil
	}

	var request orchestrationJobRequest
	if err := json.Unmarshal([]byte(job.RequestJSON), &request); err != nil {
		now := time.Now()
		job.Status = "failed"
		job.LastError = "Invalid job request snapshot: " + err.Error()
		job.CompletedAt = &now
		_, updateErr := uc.orchestrationRepo.UpdateJobIfStatus(job, "running")
		return updateErr
	}
	jobTimeout := normalizeOrchestrationJobTimeout(request.TimeoutSeconds)
	ctx, cancel := context.WithTimeout(context.Background(), jobTimeout)
	uc.registerActiveJobCancel(job.ID, cancel)
	defer func() {
		cancel()
		uc.unregisterActiveJobCancel(job.ID)
	}()

	callTimeout := time.Duration(0)
	if request.TimeoutSeconds > 0 {
		callTimeout = jobTimeout
	}
	answer, err := uc.orchestrateMessageWithJobTimeout(ctx, job.ConversationID, request.AgentID, normalizeOrchestrationMode(request.Mode), request.Messages, nil, false, job.ID, callTimeout)
	finishedAt := time.Now()
	if err != nil {
		if controlErr := uc.jobControlError(job.ID); controlErr != nil {
			err = controlErr
		}
		if errors.Is(err, errOrchestrationCancelled) {
			job.Status = "cancelled"
			job.LastError = "Cancelled by user."
			job.CompletedAt = &finishedAt
			if updated, updateErr := uc.orchestrationRepo.UpdateJobIfStatus(job, "running", "cancelling"); updateErr != nil {
				return updateErr
			} else if !updated {
				return nil
			}
			return nil
		}
		if errors.Is(err, errOrchestrationPaused) {
			job.Status = "paused"
			job.LastError = "Paused by user."
			job.CompletedAt = nil
			if updated, updateErr := uc.orchestrationRepo.UpdateJobIfStatus(job, "running", "pausing"); updateErr != nil {
				return updateErr
			} else if !updated {
				return nil
			}
			return nil
		}
		if errors.Is(err, context.DeadlineExceeded) {
			job.Status = "failed"
			job.LastError = "Orchestration job timed out."
			job.CompletedAt = &finishedAt
			_, updateErr := uc.orchestrationRepo.UpdateJobIfStatus(job, "running")
			return updateErr
		}
		job.LastError = err.Error()
		if job.Attempts < job.MaxAttempts && shouldAutoRetryOrchestrationJob(err) {
			job.Status = "queued"
			job.CompletedAt = nil
			updated, updateErr := uc.orchestrationRepo.UpdateJobIfStatus(job, "running")
			if updateErr != nil {
				return updateErr
			}
			if updated {
				uc.enqueueJobID(job.ID)
			}
			return err
		}
		job.Status = "failed"
		job.CompletedAt = &finishedAt
		_, updateErr := uc.orchestrationRepo.UpdateJobIfStatus(job, "running")
		return updateErr
	}

	latest, latestErr := uc.orchestrationRepo.GetJobByID(job.ID)
	if latestErr == nil {
		switch latest.Status {
		case "cancelling", "cancelled":
			latest.Status = "cancelled"
			latest.LastError = "Cancelled by user."
			latest.CompletedAt = &finishedAt
			_, err := uc.orchestrationRepo.UpdateJobIfStatus(latest, "cancelling", "cancelled")
			return err
		case "pausing", "paused":
			latest.Status = "paused"
			latest.LastError = "Paused by user."
			latest.CompletedAt = nil
			_, err := uc.orchestrationRepo.UpdateJobIfStatus(latest, "pausing", "paused")
			return err
		}
	}

	job.Status = "completed"
	job.Result = answer
	job.LastError = ""
	job.CompletedAt = &finishedAt
	var assistantMessage *entity.Message
	if answer != "" {
		assistantMessage = &entity.Message{
			ID:             uuid.New().String(),
			ConversationID: job.ConversationID,
			Role:           "assistant",
			Content:        answer,
			CreatedAt:      finishedAt,
		}
	}
	completed, err := uc.orchestrationRepo.CompleteJobWithMessage(job, assistantMessage)
	if err != nil {
		job.Status = "failed"
		job.LastError = "Failed to save completed job: " + err.Error()
		job.CompletedAt = &finishedAt
		_, _ = uc.orchestrationRepo.UpdateJobIfStatus(job, "running")
		return err
	}
	if !completed {
		latest, latestErr := uc.orchestrationRepo.GetJobByID(job.ID)
		if latestErr != nil {
			return latestErr
		}
		switch latest.Status {
		case "cancelling", "cancelled":
			latest.Status = "cancelled"
			latest.LastError = "Cancelled by user."
			latest.CompletedAt = &finishedAt
			_, err := uc.orchestrationRepo.UpdateJobIfStatus(latest, "cancelling", "cancelled")
			return err
		case "pausing", "paused":
			latest.Status = "paused"
			latest.LastError = "Paused by user."
			latest.CompletedAt = nil
			_, err := uc.orchestrationRepo.UpdateJobIfStatus(latest, "pausing", "paused")
			return err
		default:
			return nil
		}
	}
	return nil
}

func marshalJobRequest(agentID string, mode string, messages []map[string]string, timeoutSeconds int) (string, error) {
	payload, err := json.Marshal(orchestrationJobRequest{
		AgentID:        agentID,
		Mode:           string(normalizeOrchestrationMode(mode)),
		Messages:       messages,
		TimeoutSeconds: timeoutSeconds,
	})
	if err != nil {
		return "", err
	}
	return string(payload), nil
}

func normalizeOrchestrationJobTimeout(seconds int) time.Duration {
	if seconds <= 0 {
		return orchestrationJobTimeout
	}
	timeout := time.Duration(seconds) * time.Second
	if timeout < minOrchestrationJobTimeout {
		return minOrchestrationJobTimeout
	}
	if timeout > maxOrchestrationJobTimeout {
		return maxOrchestrationJobTimeout
	}
	return timeout
}
