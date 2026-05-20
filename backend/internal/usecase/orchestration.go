package usecase

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"hermes-backend/internal/domain/entity"
	"hermes-backend/internal/domain/repository"
	"hermes-backend/internal/domain/service"

	"github.com/google/uuid"
)

// OrchestrationEmitter streams high-level orchestration events back to the caller.
type OrchestrationEmitter func(eventType string, payload any) error

type orchestrationPlan struct {
	Tasks []orchestrationTask `json:"tasks"`
}

type orchestrationTask struct {
	ID                   string   `json:"id,omitempty"`
	AgentID              string   `json:"agent_id"`
	Purpose              string   `json:"purpose"`
	Prompt               string   `json:"prompt"`
	DependsOn            []string `json:"depends_on,omitempty"`
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
}

type agentCallPlan struct {
	Answer string              `json:"answer"`
	Calls  []orchestrationTask `json:"calls"`
}

type specialistResult struct {
	AgentID    string
	AgentName  string
	Role       string
	Purpose    string
	Content    string
	CallID     string
	TaskID     string
	Status     string
	Score      float64
	Evaluation string
}

type monitorEvent struct {
	ID           string `json:"id"`
	CallID       string `json:"call_id,omitempty"`
	ParentCallID string `json:"parent_call_id,omitempty"`
	Kind         string `json:"kind"`
	Status       string `json:"status"`
	Round        int    `json:"round,omitempty"`
	FromAgent    string `json:"from_agent,omitempty"`
	ToAgent      string `json:"to_agent,omitempty"`
	ToRole       string `json:"to_role,omitempty"`
	Label        string `json:"label"`
	Detail       string `json:"detail,omitempty"`
	FullDetail   string `json:"full_detail,omitempty"`
	Timestamp    string `json:"timestamp"`
}

type aiCallAuditContext struct {
	ConversationID string
	Round          int
	CallID         string
	ParentCallID   string
	FromAgent      string
	ToAgent        string
	ToRole         string
	Label          string
	Attempt        int
}

type blackboardEntry struct {
	ID        string            `json:"id"`
	CallID    string            `json:"call_id,omitempty"`
	Round     int               `json:"round,omitempty"`
	AgentName string            `json:"agent_name,omitempty"`
	Role      string            `json:"role,omitempty"`
	Category  string            `json:"category,omitempty"`
	Key       string            `json:"key"`
	Label     string            `json:"label"`
	Content   string            `json:"content"`
	Status    string            `json:"status"`
	Metadata  map[string]string `json:"metadata,omitempty"`
	Timestamp string            `json:"timestamp"`
}

type agentExecutionConfig struct {
	MaxDepth          int
	MaxChildCalls     int
	MaxParallelCalls  int
	Timeout           time.Duration
	DelegationEnabled bool
}

type resultScore struct {
	CallID    string  `json:"call_id"`
	AgentName string  `json:"agent_name"`
	Score     float64 `json:"score"`
	Reason    string  `json:"reason"`
}

type scoreSheet struct {
	Scores []resultScore `json:"scores"`
}

type orchestrationMode string

const (
	maxOrchestrationRounds       = 2
	defaultNestedAgentDepth      = 3
	maxNestedAgentDepth          = 8
	defaultChildCallsPerAgent    = 2
	maxChildCallsPerAgent        = 8
	defaultParallelCallsPerAgent = 2
	maxParallelCallsPerAgent     = 8
	maxParallelHubCalls          = 3
	maxTotalAgentCalls           = 12
	maxDAGWaves                  = 6
	agentCallRetries             = 1
	agentCallTimeout             = 90 * time.Second
	agentCallPlanningTimeout     = 30 * time.Second
	defaultAgentCallsPerMinute   = 12
	defaultAgentCallsPerDay      = 240
	defaultAgentTokensPerDay     = 200000
	blackboardPromptEntryLimit   = 50000
	blackboardPromptTotalLimit   = 120000

	orchestrationModeAuto     orchestrationMode = "auto"
	orchestrationModeParallel orchestrationMode = "parallel"
	orchestrationModePipeline orchestrationMode = "pipeline"
	orchestrationModeDebate   orchestrationMode = "debate"
	orchestrationModeVoting   orchestrationMode = "voting"
)

type orchestrationRuntime struct {
	mu              sync.Mutex
	totalAgentCalls int
	blackboardMu    sync.RWMutex
	blackboard      []blackboardEntry
	failedAgentMu   sync.RWMutex
	failedAgentIDs  map[string]bool
	ctx             context.Context
	jobID           string
	controlMu       sync.RWMutex
	controlErr      error
}

func (r *orchestrationRuntime) reserveAgentCall() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.totalAgentCalls >= maxTotalAgentCalls {
		return false
	}
	r.totalAgentCalls++
	return true
}

func (r *orchestrationRuntime) addBlackboardEntry(entry blackboardEntry) {
	r.blackboardMu.Lock()
	defer r.blackboardMu.Unlock()
	r.blackboard = append(r.blackboard, entry)
}

func (r *orchestrationRuntime) snapshotBlackboard() []blackboardEntry {
	r.blackboardMu.RLock()
	defer r.blackboardMu.RUnlock()
	entries := make([]blackboardEntry, len(r.blackboard))
	copy(entries, r.blackboard)
	return entries
}

func (r *orchestrationRuntime) recordFailedAgent(agentID string) {
	if r == nil || strings.TrimSpace(agentID) == "" {
		return
	}
	r.failedAgentMu.Lock()
	defer r.failedAgentMu.Unlock()
	if r.failedAgentIDs == nil {
		r.failedAgentIDs = map[string]bool{}
	}
	r.failedAgentIDs[agentID] = true
}

func (r *orchestrationRuntime) failedAgentsSnapshot() map[string]bool {
	if r == nil {
		return nil
	}
	r.failedAgentMu.RLock()
	defer r.failedAgentMu.RUnlock()
	if len(r.failedAgentIDs) == 0 {
		return nil
	}
	failed := make(map[string]bool, len(r.failedAgentIDs))
	for agentID, value := range r.failedAgentIDs {
		failed[agentID] = value
	}
	return failed
}

func (r *orchestrationRuntime) setControlError(err error) {
	if r == nil || err == nil {
		return
	}
	r.controlMu.Lock()
	defer r.controlMu.Unlock()
	if r.controlErr == nil {
		r.controlErr = err
	}
}

func (r *orchestrationRuntime) stopError() error {
	if r == nil {
		return nil
	}
	if r.ctx != nil && r.ctx.Err() != nil {
		return r.ctx.Err()
	}
	r.controlMu.RLock()
	defer r.controlMu.RUnlock()
	return r.controlErr
}

func (r *orchestrationRuntime) context() context.Context {
	if r == nil || r.ctx == nil {
		return context.Background()
	}
	return r.ctx
}

func synchronizedEmitter(emit OrchestrationEmitter) OrchestrationEmitter {
	if emit == nil {
		return nil
	}
	var mu sync.Mutex
	return func(eventType string, payload any) error {
		mu.Lock()
		defer mu.Unlock()
		return emit(eventType, payload)
	}
}

func (uc *ChatUseCase) checkJobControl(runtime *orchestrationRuntime) error {
	if runtime == nil {
		return nil
	}
	if err := runtime.stopError(); err != nil {
		return err
	}
	if runtime.jobID == "" || uc.orchestrationRepo == nil {
		return nil
	}

	job, err := uc.orchestrationRepo.GetJobByID(runtime.jobID)
	if err != nil {
		return nil
	}
	switch job.Status {
	case "cancelling", "cancelled":
		runtime.setControlError(errOrchestrationCancelled)
		return errOrchestrationCancelled
	case "pausing", "paused":
		runtime.setControlError(errOrchestrationPaused)
		return errOrchestrationPaused
	default:
		return nil
	}
}

func normalizeOrchestrationMode(mode string) orchestrationMode {
	switch orchestrationMode(strings.ToLower(strings.TrimSpace(mode))) {
	case orchestrationModeParallel:
		return orchestrationModeParallel
	case orchestrationModePipeline:
		return orchestrationModePipeline
	case orchestrationModeDebate:
		return orchestrationModeDebate
	case orchestrationModeVoting:
		return orchestrationModeVoting
	default:
		return orchestrationModeAuto
	}
}

// OrchestrateMessage plans a multi-agent workflow and returns the final answer.
func (uc *ChatUseCase) OrchestrateMessage(conversationID string, agentID string, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	return uc.OrchestrateMessageWithMode(conversationID, agentID, string(orchestrationModeAuto), messages, emit)
}

// OrchestrateMessageWithMode plans a multi-agent workflow using a specific policy mode.
func (uc *ChatUseCase) OrchestrateMessageWithMode(conversationID string, agentID string, mode string, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	return uc.OrchestrateMessageWithModeContext(context.Background(), conversationID, agentID, mode, messages, emit)
}

func (uc *ChatUseCase) OrchestrateMessageWithModeContext(ctx context.Context, conversationID string, agentID string, mode string, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	return uc.orchestrateMessageWithContext(ctx, conversationID, agentID, normalizeOrchestrationMode(mode), messages, emit, false)
}

// OrchestrateMessageStream plans a multi-agent workflow and streams the final hub answer.
func (uc *ChatUseCase) OrchestrateMessageStream(conversationID string, agentID string, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	return uc.OrchestrateMessageStreamWithMode(conversationID, agentID, string(orchestrationModeAuto), messages, emit)
}

// OrchestrateMessageStreamWithMode plans a multi-agent workflow using a specific policy mode and streams the final hub answer.
func (uc *ChatUseCase) OrchestrateMessageStreamWithMode(conversationID string, agentID string, mode string, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	return uc.OrchestrateMessageStreamWithModeContext(context.Background(), conversationID, agentID, mode, messages, emit)
}

func (uc *ChatUseCase) OrchestrateMessageStreamWithModeContext(ctx context.Context, conversationID string, agentID string, mode string, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	return uc.orchestrateMessageWithContext(ctx, conversationID, agentID, normalizeOrchestrationMode(mode), messages, emit, true)
}

func (uc *ChatUseCase) orchestrateMessage(conversationID string, agentID string, mode orchestrationMode, messages []map[string]string, emit OrchestrationEmitter, streamFinal bool) (string, error) {
	return uc.orchestrateMessageWithContext(context.Background(), conversationID, agentID, mode, messages, emit, streamFinal)
}

func (uc *ChatUseCase) orchestrateMessageWithContext(ctx context.Context, conversationID string, agentID string, mode orchestrationMode, messages []map[string]string, emit OrchestrationEmitter, streamFinal bool) (string, error) {
	return uc.orchestrateMessageWithJob(ctx, conversationID, agentID, mode, messages, emit, streamFinal, "")
}

func (uc *ChatUseCase) orchestrateMessageWithJob(ctx context.Context, conversationID string, agentID string, mode orchestrationMode, messages []map[string]string, emit OrchestrationEmitter, streamFinal bool, jobID string) (finalAnswer string, finalErr error) {
	if ctx == nil {
		ctx = context.Background()
	}
	emit = synchronizedEmitter(emit)

	hub, hubService, err := uc.resolveHub(agentID)
	if err != nil {
		return "", err
	}

	agents, err := uc.agentRepo.GetAgents()
	if err != nil {
		return "", fmt.Errorf("failed to list agents: %w", err)
	}

	delegates := filterDelegateAgents(agents, hub)
	hubName := displayHubName(hub)
	rootCallID := jobID
	var inlineJob *entity.OrchestrationJob
	if rootCallID == "" {
		rootCallID = uuid.New().String()
		if uc.orchestrationRepo != nil && conversationID != "" {
			requestJSON, err := marshalJobRequest(agentID, string(mode), messages)
			if err == nil {
				now := time.Now()
				inlineJob = &entity.OrchestrationJob{
					ID:             rootCallID,
					ConversationID: conversationID,
					AgentID:        agentID,
					Mode:           string(mode),
					Status:         "running",
					Attempts:       1,
					MaxAttempts:    1,
					RequestJSON:    requestJSON,
					StartedAt:      &now,
					CreatedAt:      now,
					UpdatedAt:      now,
				}
				_ = uc.orchestrationRepo.CreateJob(inlineJob)
			}
		}
	}
	if inlineJob != nil {
		defer func() {
			finishedAt := time.Now()
			inlineJob.CompletedAt = &finishedAt
			if finalErr != nil {
				if finalErr == errOrchestrationCancelled {
					inlineJob.Status = "cancelled"
				} else if finalErr == errOrchestrationPaused {
					inlineJob.Status = "paused"
					inlineJob.CompletedAt = nil
				} else {
					inlineJob.Status = "failed"
				}
				inlineJob.LastError = finalErr.Error()
			} else {
				inlineJob.Status = "completed"
				inlineJob.Result = finalAnswer
				inlineJob.LastError = ""
			}
			_ = uc.orchestrationRepo.UpdateJob(inlineJob)
		}()
	}
	runtime := &orchestrationRuntime{ctx: ctx, jobID: rootCallID}
	if len(delegates) == 0 {
		emitToolProgress(emit, "🧭", "No specialist agents registered, answering directly")
		uc.emitMonitorCallEvent(conversationID, emit, 0, "fallback", "skipped", rootCallID, "", hubName, "", "", "No specialist agents", "Answering directly because no non-hub agents are registered.")
		return uc.answerWithHub(runtime.context(), hubService, messages, emit, streamFinal, aiCallAuditContext{
			ConversationID: conversationID,
			Round:          0,
			CallID:         rootCallID,
			FromAgent:      "Backend",
			ToAgent:        hubName,
			Label:          "Direct hub fallback",
		})
	}

	userRequest := lastUserMessage(messages)
	results := make([]specialistResult, 0, 4)
	planHistory := messages
	plannerTranscript := ""
	emitToolProgress(emit, "mode", fmt.Sprintf("Orchestration policy: %s", mode))
	uc.emitMonitorCallEvent(conversationID, emit, 0, "policy", "done", rootCallID, "", hubName, "", "", fmt.Sprintf("Policy: %s", mode), policyDescription(mode))
	if err := uc.checkJobControl(runtime); err != nil {
		return "", err
	}

	if mode == orchestrationModeDebate {
		results, plannerTranscript = uc.runDebatePolicy(conversationID, emit, rootCallID, hubName, delegates, userRequest, runtime)
	} else if mode == orchestrationModeVoting {
		results, plannerTranscript = uc.runVotingPolicy(conversationID, emit, rootCallID, hubName, delegates, userRequest, runtime)
	} else {
		for round := 1; round <= maxOrchestrationRounds; round++ {
			if err := uc.checkJobControl(runtime); err != nil {
				return "", err
			}
			emitToolProgress(emit, "🧭", fmt.Sprintf("Planning specialist handoff (round %d)", round))
			uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "running", rootCallID, "", hubName, "", "", fmt.Sprintf("Planning round %d", round), userRequest)

			availableDelegates := filterAgentsByBlocked(delegates, runtime.failedAgentsSnapshot())
			if len(availableDelegates) == 0 {
				uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "skipped", rootCallID, "", hubName, "", "", "No callable specialists", "All specialist agents are unavailable or failed in this job.")
				break
			}

			plan, planText, err := uc.buildOrchestrationPlan(runtime.context(), hubService, hub, availableDelegates, userRequest, planHistory, results, round, mode, conversationID, emit, rootCallID, hubName)
			if err != nil || len(plan.Tasks) == 0 {
				if err != nil {
					emitToolProgress(emit, "⚠️", "Planner fallback: "+err.Error())
					uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "error", rootCallID, "", hubName, "", "", "Planner fallback", err.Error())
					if len(results) == 0 {
						return uc.answerWithHub(runtime.context(), hubService, messages, emit, streamFinal, aiCallAuditContext{
							ConversationID: conversationID,
							Round:          round,
							CallID:         rootCallID,
							FromAgent:      "Backend",
							ToAgent:        hubName,
							Label:          "Planner fallback answer",
						})
					}
				} else {
					uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "skipped", rootCallID, "", hubName, "", "", "No further handoff needed", "Planner returned no specialist tasks.")
				}
				break
			}
			plannerTranscript += fmt.Sprintf("\n\nRound %d planner output:\n%s", round, planText)

			emitReasoning(emit, formatPlanSummary(plan, availableDelegates, round))
			uc.emitMonitorCallEvent(conversationID, emit, round, "plan", "done", rootCallID, "", hubName, "", "", fmt.Sprintf("%d specialist task(s) planned", len(plan.Tasks)), formatPlanSummary(plan, availableDelegates, round))

			var roundResults []specialistResult
			if mode == orchestrationModePipeline {
				roundResults = uc.runDAGAgentTasks(conversationID, emit, round, rootCallID, hubName, availableDelegates, userRequest, plan.Tasks, 1, map[string]bool{}, runtime, 1)
			} else {
				roundResults = uc.runDAGAgentTasks(conversationID, emit, round, rootCallID, hubName, availableDelegates, userRequest, plan.Tasks, 1, map[string]bool{}, runtime, maxParallelHubCalls)
			}
			results = append(results, roundResults...)
			if len(roundResults) == 0 {
				break
			}

			planHistory = append(messages, map[string]string{
				"role":    "assistant",
				"content": "Specialist results so far:\n" + formatSpecialistResults(results),
			})
		}
	}

	if err := runtime.stopError(); err != nil {
		return "", err
	}
	if len(results) == 0 {
		uc.emitMonitorCallEvent(conversationID, emit, 0, "fallback", "skipped", rootCallID, "", hubName, "", "", "No usable specialist results", "Answering directly with the hub.")
		return uc.answerWithHub(runtime.context(), hubService, messages, emit, streamFinal, aiCallAuditContext{
			ConversationID: conversationID,
			Round:          0,
			CallID:         rootCallID,
			FromAgent:      "Backend",
			ToAgent:        hubName,
			Label:          "No usable specialist results answer",
		})
	}

	if err := uc.checkJobControl(runtime); err != nil {
		return "", err
	}
	emitToolProgress(emit, "🧩", "Synthesizing specialist results")
	uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "running", rootCallID, "", hubName, "", "", "Synthesizing specialist results", fmt.Sprintf("%d result(s) returned to hub.", len(results)))
	blackboardSnapshot := formatBlackboardSnapshot(runtime.snapshotBlackboard())
	scores := uc.scoreSpecialistResults(runtime.context(), hubService, userRequest, results, blackboardSnapshot, conversationID, emit, rootCallID, hubName)
	applyScoresToResults(results, scores)
	scoreSummary := formatScoreSheet(scores)
	if len(scores) > 0 {
		uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "evaluation_scores", "Evaluation scores", scoreSummary, "done")
	}
	finalMessages := []map[string]string{
		{
			"role":    "system",
			"content": "You are the hub orchestrator. Synthesize specialist outputs into one clear final answer for the user. Do not mention internal JSON. Answer in the user's language.",
		},
		{
			"role": "user",
			"content": fmt.Sprintf(
				"Orchestration policy:\n%s - %s\n\nOriginal user request:\n%s\n\nPlanner/policy transcript:\n%s\n\nShared workspace:\n%s\n\nEvaluation scores:\n%s\n\nSpecialist results:\n%s\n\nFor voting policy, explicitly compare the independent answers and choose the strongest final answer. For debate policy, resolve the critique and revision into a clear final response.",
				mode,
				policyDescription(mode),
				userRequest,
				plannerTranscript,
				blackboardSnapshot,
				scoreSummary,
				formatSpecialistResults(results),
			),
		},
	}

	finalAnswer, err = uc.answerWithHub(runtime.context(), hubService, finalMessages, emit, streamFinal, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          0,
		CallID:         rootCallID,
		FromAgent:      "Backend",
		ToAgent:        hubName,
		Label:          "Final synthesis",
	})
	if err != nil {
		uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "error", rootCallID, "", hubName, "", "", "Synthesis failed", err.Error())
		return "", err
	}
	uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "final_synthesis", "Final synthesis", finalAnswer, "done")
	uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "done", rootCallID, "", hubName, "", "", "Final answer ready", finalAnswer)
	return finalAnswer, nil
}

func (uc *ChatUseCase) runSpecialistTasks(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, hubName string, delegates []entity.Agent, userRequest string, tasks []orchestrationTask, runtime *orchestrationRuntime) []specialistResult {
	return uc.runParallelAgentTasks(conversationID, emit, round, parentCallID, hubName, delegates, userRequest, tasks, 1, map[string]bool{}, runtime, maxParallelHubCalls)
}

func (uc *ChatUseCase) runDAGAgentTasks(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, callerName string, delegates []entity.Agent, userRequest string, tasks []orchestrationTask, depth int, lineage map[string]bool, runtime *orchestrationRuntime, limit int) []specialistResult {
	if len(tasks) == 0 {
		return nil
	}
	if limit < 1 {
		limit = 1
	}

	pending := make(map[string]orchestrationTask, len(tasks))
	pendingOrder := make([]string, 0, len(tasks))
	finished := make(map[string]bool, len(tasks))
	statusByTaskID := make(map[string]string, len(tasks))
	for index, task := range tasks {
		if task.ID == "" {
			task.ID = fmt.Sprintf("task_%d", index+1)
		}
		pending[task.ID] = task
		pendingOrder = append(pendingOrder, task.ID)
	}

	results := make([]specialistResult, 0, len(tasks))
	for wave := 1; wave <= maxDAGWaves && len(pending) > 0; wave++ {
		if err := uc.checkJobControl(runtime); err != nil {
			uc.emitMonitorCallEvent(conversationID, emit, round, "job", "skipped", parentCallID, "", callerName, "", "", "Job stopped", err.Error())
			break
		}
		ready := make([]orchestrationTask, 0, len(pending))
		nextPendingOrder := make([]string, 0, len(pendingOrder))
		for _, id := range pendingOrder {
			task, ok := pending[id]
			if !ok {
				continue
			}
			if dependenciesFinished(task.DependsOn, finished) {
				ready = append(ready, task)
				delete(pending, id)
			} else {
				nextPendingOrder = append(nextPendingOrder, id)
			}
		}
		pendingOrder = nextPendingOrder
		if len(ready) == 0 {
			uc.emitMonitorCallEvent(conversationID, emit, round, "dag", "error", parentCallID, "", callerName, "", "", "DAG dependency deadlock", formatTaskList(tasks, delegates))
			break
		}

		executableReady := make([]orchestrationTask, 0, len(ready))
		skippedResults := make([]specialistResult, 0)
		for index := range ready {
			warning := dependencyWarning(ready[index].DependsOn, statusByTaskID)
			if warning == "" {
				executableReady = append(executableReady, ready[index])
				continue
			}

			agentPtr := findAgentByID(delegates, ready[index].AgentID)
			if shouldSkipAfterDependencyFailure(agentPtr, ready[index]) {
				skipped := skippedDependencyResult(ready[index], agentPtr, warning)
				uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", "skipped", uuid.New().String(), parentCallID, callerName, skipped.AgentName, skipped.Role, skipped.Purpose, skipped.Content)
				skippedResults = append(skippedResults, skipped)
				continue
			}

			uc.emitMonitorCallEvent(conversationID, emit, round, "fallback", "done", parentCallID, "", callerName, "", "", "Dependency degraded; continuing", warning)
			ready[index].Prompt = strings.TrimSpace(ready[index].Prompt + "\n\nDependency warning: " + warning + "\nContinue with the available shared workspace. If data is missing, say what is missing and proceed with safe assumptions instead of blocking.")
			executableReady = append(executableReady, ready[index])
		}
		ready = executableReady

		uc.emitMonitorCallEvent(conversationID, emit, round, "dag", "running", parentCallID, "", callerName, "", "", fmt.Sprintf("DAG wave %d: %d task(s)", wave, len(ready)), formatTaskList(ready, delegates))
		var waveResults []specialistResult
		if len(ready) > 0 {
			if limit == 1 {
				waveResults = uc.runSequentialAgentTasks(conversationID, emit, round, parentCallID, callerName, delegates, userRequest, ready, depth, lineage, runtime)
			} else {
				waveResults = uc.runParallelAgentTasks(conversationID, emit, round, parentCallID, callerName, delegates, userRequest, ready, depth, lineage, runtime, limit)
			}
		}
		waveResults = append(skippedResults, waveResults...)
		results = append(results, waveResults...)
		for _, result := range waveResults {
			if result.TaskID != "" {
				finished[result.TaskID] = true
				statusByTaskID[result.TaskID] = result.Status
			}
		}
		uc.emitMonitorCallEvent(conversationID, emit, round, "dag", "done", parentCallID, "", callerName, "", "", fmt.Sprintf("DAG wave %d complete", wave), formatSpecialistResults(waveResults))
	}

	if len(pending) > 0 {
		uc.emitMonitorCallEvent(conversationID, emit, round, "dag", "skipped", parentCallID, "", callerName, "", "", fmt.Sprintf("%d DAG task(s) not run", len(pending)), "Some tasks were still waiting on unresolved dependencies.")
	}
	return compactSpecialistResults(results)
}

func (uc *ChatUseCase) runSequentialAgentTasks(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, callerName string, delegates []entity.Agent, userRequest string, tasks []orchestrationTask, depth int, lineage map[string]bool, runtime *orchestrationRuntime) []specialistResult {
	results := make([]specialistResult, 0, len(tasks))
	for _, task := range tasks {
		agentPtr := findAgentByID(delegates, task.AgentID)
		if agentPtr == nil {
			continue
		}

		childLineage := cloneLineage(lineage)
		childLineage[agentPtr.ID] = true
		results = append(results, uc.executeAgentTask(conversationID, emit, round, parentCallID, callerName, delegates, userRequest, task, *agentPtr, depth, childLineage, runtime))
	}
	return compactSpecialistResults(results)
}

func (uc *ChatUseCase) runDebatePolicy(conversationID string, emit OrchestrationEmitter, rootCallID string, hubName string, delegates []entity.Agent, userRequest string, runtime *orchestrationRuntime) ([]specialistResult, string) {
	primary := findFirstAgentByRole(delegates, "coder", "developer", "writer", "general")
	critic := findFirstAgentByRole(delegates, "reviewer", "qa", "researcher", "general")
	if primary == nil || critic == nil {
		return nil, "Debate policy fallback: missing primary or critic agents."
	}

	uc.emitMonitorCallEvent(conversationID, emit, 1, "plan", "done", rootCallID, "", hubName, "", "", "Debate loop planned", fmt.Sprintf("%s drafts, %s critiques, then they repeat once.", primary.Name, critic.Name))

	results := make([]specialistResult, 0, 4)
	draft := uc.executeAgentTask(conversationID, emit, 1, rootCallID, hubName, delegates, userRequest, orchestrationTask{
		AgentID: primary.ID,
		Purpose: "Draft proposal",
		Prompt:  "Create the strongest first answer or implementation plan for the user's request. Be concrete and include tradeoffs.",
	}, *primary, 1, map[string]bool{primary.ID: true}, runtime)
	results = append(results, draft)

	critique := uc.executeAgentTask(conversationID, emit, 1, rootCallID, hubName, delegates, userRequest, orchestrationTask{
		AgentID: critic.ID,
		Purpose: "Critique draft",
		Prompt:  fmt.Sprintf("Review this draft for correctness, gaps, risks, and missing tests. Return actionable critique only.\n\nDraft:\n%s", draft.Content),
	}, *critic, 1, map[string]bool{critic.ID: true}, runtime)
	results = append(results, critique)

	revision := uc.executeAgentTask(conversationID, emit, 2, rootCallID, hubName, delegates, userRequest, orchestrationTask{
		AgentID: primary.ID,
		Purpose: "Revise proposal",
		Prompt:  fmt.Sprintf("Revise your draft using the critique. Keep the best parts, fix the weaknesses, and produce a final candidate answer.\n\nOriginal draft:\n%s\n\nCritique:\n%s", draft.Content, critique.Content),
	}, *primary, 1, map[string]bool{primary.ID: true}, runtime)
	results = append(results, revision)

	finalReview := uc.executeAgentTask(conversationID, emit, 2, rootCallID, hubName, delegates, userRequest, orchestrationTask{
		AgentID: critic.ID,
		Purpose: "Final review",
		Prompt:  fmt.Sprintf("Do a final review of the revised candidate. Say what is now acceptable, what still worries you, and the final recommendation.\n\nRevised candidate:\n%s", revision.Content),
	}, *critic, 1, map[string]bool{critic.ID: true}, runtime)
	results = append(results, finalReview)

	return compactSpecialistResults(results), "Debate policy: draft -> critique -> revision -> final review."
}

func (uc *ChatUseCase) runVotingPolicy(conversationID string, emit OrchestrationEmitter, rootCallID string, hubName string, delegates []entity.Agent, userRequest string, runtime *orchestrationRuntime) ([]specialistResult, string) {
	voters := selectVotingAgents(delegates, maxParallelHubCalls)
	if len(voters) == 0 {
		return nil, "Voting policy fallback: no voters available."
	}

	tasks := make([]orchestrationTask, 0, len(voters))
	for _, voter := range voters {
		tasks = append(tasks, orchestrationTask{
			AgentID: voter.ID,
			Purpose: "Independent vote",
			Prompt:  "Answer the user's request independently. Do not coordinate with other agents. Include your confidence level and the key reason for your recommendation.",
		})
	}

	uc.emitMonitorCallEvent(conversationID, emit, 1, "plan", "done", rootCallID, "", hubName, "", "", fmt.Sprintf("Voting pool: %d agent(s)", len(tasks)), formatTaskList(tasks, delegates))
	results := uc.runParallelAgentTasks(conversationID, emit, 1, rootCallID, hubName, delegates, userRequest, tasks, 1, map[string]bool{}, runtime, maxParallelHubCalls)
	return results, "Voting policy: multiple agents answered independently; the hub must compare and choose the best final answer."
}

func (uc *ChatUseCase) runParallelAgentTasks(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, callerName string, delegates []entity.Agent, userRequest string, tasks []orchestrationTask, depth int, lineage map[string]bool, runtime *orchestrationRuntime, limit int) []specialistResult {
	if limit < 1 {
		limit = 1
	}

	results := make([]specialistResult, len(tasks))
	var wg sync.WaitGroup
	sem := make(chan struct{}, limit)

	for index, task := range tasks {
		if uc.checkJobControl(runtime) != nil {
			break
		}
		agentPtr := findAgentByID(delegates, task.AgentID)
		if agentPtr == nil {
			continue
		}

		index := index
		task := task
		agentValue := *agentPtr
		wg.Add(1)
		go func() {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			if uc.checkJobControl(runtime) != nil {
				return
			}

			childLineage := cloneLineage(lineage)
			childLineage[agentValue.ID] = true
			results[index] = uc.executeAgentTask(conversationID, emit, round, parentCallID, callerName, delegates, userRequest, task, agentValue, depth, childLineage, runtime)
		}()
	}

	wg.Wait()
	return compactSpecialistResults(results)
}

func (uc *ChatUseCase) executeAgentTask(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, callerName string, delegates []entity.Agent, userRequest string, task orchestrationTask, agent entity.Agent, depth int, lineage map[string]bool, runtime *orchestrationRuntime) specialistResult {
	callID := uuid.New().String()
	if err := uc.checkJobControl(runtime); err != nil {
		detail := err.Error()
		status := "cancelled"
		if err == errOrchestrationPaused {
			status = "paused"
		}
		uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", status, callID, parentCallID, callerName, agent.Name, agent.Role, task.Purpose, detail)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: detail, CallID: callID, TaskID: task.ID, Status: status}
	}
	if !runtime.reserveAgentCall() {
		detail := fmt.Sprintf("Call budget exceeded (%d agent calls).", maxTotalAgentCalls)
		uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", "skipped", callID, parentCallID, callerName, agent.Name, agent.Role, task.Purpose, detail)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: detail, CallID: callID, TaskID: task.ID, Status: "skipped"}
	}

	emitToolProgress(emit, agentEmoji(agent.Role), fmt.Sprintf("%s: %s", agent.Name, task.Purpose))
	handoffWorkspace := formatBlackboardSnapshot(runtime.snapshotBlackboard())
	uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", "running", callID, parentCallID, callerName, agent.Name, agent.Role, task.Purpose, formatHandoffDetail(userRequest, task, handoffWorkspace))

	if err := uc.reserveAgentBudget(agent, userRequest+"\n"+task.Purpose+"\n"+task.Prompt); err != nil {
		output := "Agent budget blocked: " + err.Error()
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Budget or rate limit blocked call", err.Error())
		uc.recordBlackboardEntry(conversationID, emit, runtime, round, callID, agent.Name, agent.Role, blackboardKey(agent.Name, task.Purpose, callID), task.Purpose, output, "error")
		runtime.recordFailedAgent(agent.ID)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: output, CallID: callID, TaskID: task.ID, Status: "error"}
	}

	agentService, err := uc.GetAgentService(agent.ID)
	if err != nil {
		output := "Agent unavailable: " + err.Error()
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Agent unavailable", err.Error())
		uc.recordBlackboardEntry(conversationID, emit, runtime, round, callID, agent.Name, agent.Role, blackboardKey(agent.Name, task.Purpose, callID), task.Purpose, output, "error")
		runtime.recordFailedAgent(agent.ID)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: output, CallID: callID, TaskID: task.ID, Status: "error"}
	}
	if err := uc.checkJobControl(runtime); err != nil {
		status := "cancelled"
		if err == errOrchestrationPaused {
			status = "paused"
		}
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: err.Error(), CallID: callID, TaskID: task.ID, Status: status}
	}

	output, err := uc.runAgentWithNestedCalls(conversationID, emit, round, callID, parentCallID, callerName, agentService, agent, delegates, userRequest, task, depth, lineage, runtime)
	status := "done"
	if err != nil {
		output = "Agent error: " + err.Error()
		status = "error"
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Agent returned an error", err.Error())
		runtime.recordFailedAgent(agent.ID)
	} else {
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "done", callID, parentCallID, agent.Name, callerName, "", "Result returned", output)
	}
	_ = uc.addAgentOutputBudget(agent, output)
	uc.recordBlackboardEntry(conversationID, emit, runtime, round, callID, agent.Name, agent.Role, blackboardKey(agent.Name, task.Purpose, callID), task.Purpose, output, status)

	return specialistResult{
		AgentID:   agent.ID,
		AgentName: agent.Name,
		Role:      agent.Role,
		Purpose:   task.Purpose,
		Content:   output,
		CallID:    callID,
		TaskID:    task.ID,
		Status:    status,
	}
}

func (uc *ChatUseCase) runAgentWithNestedCalls(conversationID string, emit OrchestrationEmitter, round int, callID string, parentCallID string, callerName string, agentService service.AIService, agent entity.Agent, delegates []entity.Agent, userRequest string, task orchestrationTask, depth int, lineage map[string]bool, runtime *orchestrationRuntime) (string, error) {
	config := agentConfig(agent)
	callableAgents := filterCallableAgentsFor(agent, delegates, lineage, runtime.failedAgentsSnapshot())
	blackboardSnapshot := formatBlackboardSnapshot(runtime.snapshotBlackboard())
	if err := uc.checkJobControl(runtime); err != nil {
		return "", err
	}
	if !config.DelegationEnabled || depth >= config.MaxDepth || len(callableAgents) == 0 {
		return uc.runDirectAgentTask(runtime.context(), conversationID, emit, round, callID, parentCallID, callerName, agentService, agent, userRequest, task, blackboardSnapshot, config.Timeout, "")
	}

	planningTimeout := minDuration(config.Timeout, agentCallPlanningTimeout)
	planText, err := uc.sendAgentMessageWithRetryTimeout(runtime.context(), agentService, agentCallPlanMessages(agent, callableAgents, userRequest, task, depth, blackboardSnapshot, config.MaxChildCalls), emit, fmt.Sprintf("%s call planning", agent.Name), planningTimeout, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          round,
		CallID:         callID,
		ParentCallID:   parentCallID,
		FromAgent:      callerName,
		ToAgent:        agent.Name,
		ToRole:         agent.Role,
	})
	if err != nil {
		uc.emitMonitorCallEvent(conversationID, emit, round, "fallback", "done", callID, parentCallID, agent.Name, "", "", fmt.Sprintf("%s call planning failed; using direct task", agent.Name), err.Error())
		return uc.runDirectAgentTask(runtime.context(), conversationID, emit, round, callID, parentCallID, callerName, agentService, agent, userRequest, task, blackboardSnapshot, config.Timeout, "after call planning fallback")
	}
	if err := uc.checkJobControl(runtime); err != nil {
		return "", err
	}

	plan, ok := parseAgentCallPlan(planText)
	if !ok {
		return planText, nil
	}

	childTasks := sanitizeTasksWithLimit(plan.Calls, callableAgents, config.MaxChildCalls, lineage)
	if len(childTasks) == 0 {
		if strings.TrimSpace(plan.Answer) != "" {
			return strings.TrimSpace(plan.Answer), nil
		}
		return planText, nil
	}

	uc.emitMonitorCallEvent(conversationID, emit, round, "plan", "done", callID, "", agent.Name, "", "", fmt.Sprintf("%s requested %d child call(s)", agent.Name, len(childTasks)), formatTaskList(childTasks, callableAgents))

	childResults := uc.runDAGAgentTasks(conversationID, emit, round, callID, agent.Name, delegates, userRequest, childTasks, depth+1, lineage, runtime, config.MaxParallelCalls)
	if err := runtime.stopError(); err != nil {
		return "", err
	}

	if len(childResults) == 0 {
		if strings.TrimSpace(plan.Answer) != "" {
			return strings.TrimSpace(plan.Answer), nil
		}
		return planText, nil
	}

	final, err := uc.sendAgentMessageWithRetryTimeout(runtime.context(), agentService, childSynthesisMessages(agent, userRequest, task, plan.Answer, childResults, formatBlackboardSnapshot(runtime.snapshotBlackboard())), emit, fmt.Sprintf("%s child synthesis", agent.Name), config.Timeout, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          round,
		CallID:         callID,
		ParentCallID:   parentCallID,
		FromAgent:      callerName,
		ToAgent:        agent.Name,
		ToRole:         agent.Role,
	})
	if err != nil {
		if strings.TrimSpace(plan.Answer) != "" {
			return strings.TrimSpace(plan.Answer) + "\n\nChild results:\n" + formatSpecialistResults(childResults), nil
		}
		return formatSpecialistResults(childResults), nil
	}
	return final, nil
}

func (uc *ChatUseCase) runDirectAgentTask(ctx context.Context, conversationID string, emit OrchestrationEmitter, round int, callID string, parentCallID string, callerName string, agentService service.AIService, agent entity.Agent, userRequest string, task orchestrationTask, blackboardSnapshot string, timeout time.Duration, labelSuffix string) (string, error) {
	label := fmt.Sprintf("%s direct task", agent.Name)
	if strings.TrimSpace(labelSuffix) != "" {
		label += " " + strings.TrimSpace(labelSuffix)
	}
	return uc.sendAgentMessageWithRetryTimeout(ctx, agentService, directAgentMessages(agent, userRequest, task, blackboardSnapshot), emit, label, timeout, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          round,
		CallID:         callID,
		ParentCallID:   parentCallID,
		FromAgent:      callerName,
		ToAgent:        agent.Name,
		ToRole:         agent.Role,
	})
}

func (uc *ChatUseCase) reserveAgentBudget(agent entity.Agent, input string) error {
	if uc.orchestrationRepo == nil {
		return nil
	}
	return uc.orchestrationRepo.ReserveAgentUsage(agent.ID, estimateTokens(input), agentQuotaLimit(agent))
}

func (uc *ChatUseCase) addAgentOutputBudget(agent entity.Agent, output string) error {
	if uc.orchestrationRepo == nil {
		return nil
	}
	return uc.orchestrationRepo.AddAgentOutputUsage(agent.ID, estimateTokens(output))
}

func agentQuotaLimit(agent entity.Agent) repository.AgentQuotaLimit {
	limit := repository.AgentQuotaLimit{
		MaxCallsPerMinute: defaultAgentCallsPerMinute,
		MaxCallsPerDay:    defaultAgentCallsPerDay,
		MaxTokensPerDay:   defaultAgentTokensPerDay,
	}
	if agent.MaxCallsPerMinute > 0 {
		limit.MaxCallsPerMinute = agent.MaxCallsPerMinute
	}
	if agent.MaxCallsPerDay > 0 {
		limit.MaxCallsPerDay = agent.MaxCallsPerDay
	}
	if agent.MaxTokensPerDay > 0 {
		limit.MaxTokensPerDay = agent.MaxTokensPerDay
	}
	return limit
}

func estimateTokens(text string) int {
	text = strings.TrimSpace(text)
	if text == "" {
		return 0
	}
	tokens := len([]rune(text)) / 4
	if tokens < 1 {
		return 1
	}
	return tokens
}

func (uc *ChatUseCase) sendAgentMessageWithRetry(aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, label string) (string, error) {
	return uc.sendAgentMessageWithRetryTimeout(context.Background(), aiService, messages, emit, label, agentCallTimeout)
}

func (uc *ChatUseCase) sendAgentMessageWithRetryTimeout(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, label string, timeout time.Duration, audits ...aiCallAuditContext) (string, error) {
	if timeout <= 0 {
		timeout = agentCallTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	var lastErr error
	for attempt := 0; attempt <= agentCallRetries; attempt++ {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if attempt > 0 {
			emitToolProgress(emit, "↻", fmt.Sprintf("Retrying %s", label))
		}
		var audit *aiCallAuditContext
		if len(audits) > 0 {
			attemptAudit := audits[0]
			attemptAudit.Label = label
			attemptAudit.Attempt = attempt + 1
			audit = &attemptAudit
		}
		output, err := uc.sendMessageWithTimeout(ctx, aiService, messages, emit, timeout, audit)
		if err == nil && strings.TrimSpace(output) != "" {
			return output, nil
		}
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if err == nil {
			err = fmt.Errorf("empty response")
		}
		lastErr = err
	}
	return "", lastErr
}

func sendMessageWithTimeout(ctx context.Context, aiService service.AIService, messages []map[string]string, timeout time.Duration) (string, error) {
	return sendMessageWithTimeoutTrace(ctx, aiService, messages, timeout)
}

func (uc *ChatUseCase) sendMessageWithTimeout(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, timeout time.Duration, audit *aiCallAuditContext) (string, error) {
	if audit == nil {
		return sendMessageWithTimeoutTrace(ctx, aiService, messages, timeout)
	}
	if timeout <= 0 {
		timeout = agentCallTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}

	uc.emitAIRequestEvent(emit, aiService, messages, audit, false)
	startedAt := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	var trace service.AITrace
	var output string
	var err error
	if traceable, ok := aiService.(service.TraceableAIService); ok {
		output, trace, err = traceable.SendMessageContextTrace(callCtx, messages)
	} else {
		output, err = aiService.SendMessageContext(callCtx, messages)
	}
	if trace.DurationMS <= 0 {
		trace.DurationMS = time.Since(startedAt).Milliseconds()
	}
	if errors.Is(err, context.DeadlineExceeded) {
		err = fmt.Errorf("agent call timed out after %s", timeout)
		trace.Error = err.Error()
	}
	uc.emitAIResponseEvent(emit, output, err, trace, audit)
	return output, err
}

func sendMessageWithTimeoutTrace(ctx context.Context, aiService service.AIService, messages []map[string]string, timeout time.Duration) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	output, err := aiService.SendMessageContext(callCtx, messages)
	if errors.Is(err, context.DeadlineExceeded) {
		return "", fmt.Errorf("agent call timed out after %s", timeout)
	}
	return output, err
}

func (uc *ChatUseCase) answerWithHub(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, stream bool, audits ...aiCallAuditContext) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var audit *aiCallAuditContext
	if len(audits) > 0 {
		audit = &audits[0]
	}
	if stream && emit != nil {
		if audit != nil {
			if audit.Label == "" {
				audit.Label = "Hub streaming response"
			}
			audit.Attempt = 1
			uc.emitAIRequestEvent(emit, aiService, messages, audit, true)
		}
		startedAt := time.Now()
		output, err := streamAssistantMessage(ctx, aiService, messages, emit)
		if audit != nil {
			trace := service.AITrace{DurationMS: time.Since(startedAt).Milliseconds()}
			uc.emitAIResponseEvent(emit, output, err, trace, audit)
		}
		return output, err
	}
	return uc.sendMessageWithTimeout(ctx, aiService, messages, emit, agentCallTimeout, audit)
}

func streamAssistantMessage(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	reader, err := aiService.StreamMessageContext(ctx, messages)
	if err != nil {
		return "", err
	}
	defer reader.Close()

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	var currentEventType string
	var accumulated strings.Builder

	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "event: ") {
			currentEventType = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
			continue
		}

		if !strings.HasPrefix(line, "data: ") {
			continue
		}

		dataStr := strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		if dataStr == "" || dataStr == "[DONE]" {
			continue
		}

		switch currentEventType {
		case "response.output_text.delta":
			var parsed struct {
				Delta string `json:"delta"`
			}
			if err := json.Unmarshal([]byte(dataStr), &parsed); err != nil {
				continue
			}
			if parsed.Delta != "" {
				accumulated.WriteString(parsed.Delta)
				_ = emit("response.output_text.delta", map[string]string{"delta": parsed.Delta})
			}
		case "response.reasoning.delta":
			var parsed struct {
				Delta string `json:"delta"`
			}
			if err := json.Unmarshal([]byte(dataStr), &parsed); err == nil && parsed.Delta != "" {
				_ = emit("response.reasoning.delta", map[string]string{"delta": parsed.Delta})
			}
		case "hermes.tool.progress":
			var parsed map[string]any
			if err := json.Unmarshal([]byte(dataStr), &parsed); err == nil {
				_ = emit("hermes.tool.progress", parsed)
			}
		case "response.completed":
			var parsed map[string]any
			if err := json.Unmarshal([]byte(dataStr), &parsed); err == nil {
				_ = emit("response.completed", parsed)
			}
		}
	}

	if err := scanner.Err(); err != nil {
		return accumulated.String(), err
	}

	return accumulated.String(), nil
}

func (uc *ChatUseCase) resolveHub(agentID string) (*entity.Agent, service.AIService, error) {
	if agentID != "" {
		agent, err := uc.agentRepo.GetAgentByID(agentID)
		if err != nil {
			return nil, nil, fmt.Errorf("selected agent not found: %w", err)
		}
		agentService, err := uc.GetAgentService(agent.ID)
		return agent, agentService, err
	}

	return nil, uc.aiService, nil
}

func (uc *ChatUseCase) buildOrchestrationPlan(
	ctx context.Context,
	hubService service.AIService,
	hub *entity.Agent,
	delegates []entity.Agent,
	userRequest string,
	messages []map[string]string,
	previousResults []specialistResult,
	round int,
	mode orchestrationMode,
	conversationID string,
	emit OrchestrationEmitter,
	rootCallID string,
	hubName string,
) (orchestrationPlan, string, error) {
	agentCatalog, err := json.MarshalIndent(agentCatalog(delegates), "", "  ")
	if err != nil {
		return orchestrationPlan{}, "", err
	}

	if hubName == "" {
		hubName = "default hub"
	}
	if hub != nil && hub.Name != "" {
		hubName = hub.Name
	}

	resultContext := "None yet."
	if len(previousResults) > 0 {
		resultContext = formatSpecialistResults(previousResults)
	}

	plannerPrompt := fmt.Sprintf(`You are %s, the hub orchestrator for a Hermes multi-agent workspace.
Choose the smallest useful set of specialist agents for the user's request.
Return strict JSON only, with this exact shape:
{
  "tasks": [
    {
      "id": "short stable task id, e.g. research_requirements",
      "agent_id": "agent id from catalog",
      "purpose": "short purpose",
      "prompt": "specific task for that agent",
      "depends_on": ["task ids that must finish before this task starts"],
      "required_capabilities": ["capability names from catalog if relevant"]
    }
  ]
}

Rules:
- Use at most 3 tasks.
- Only choose agent_id values that exist in the catalog.
- If a specialist is not useful, return {"tasks":[]}.
- If previous specialist results are enough, return {"tasks":[]}.
- The prompt must be self-contained.
- Current policy is %s: %s
- Use depends_on when a task needs another task's output first; otherwise use [].
- Use required_capabilities to explain why the chosen agent matches the task.
- For pipeline policy, order tasks by dependency because they will run one at a time.
- For parallel or auto policy, prefer independent tasks that can run at the same time.
- This is planning round %d of %d.

Agent catalog:
%s

Conversation context:
%s

Previous specialist results:
%s

User request:
%s`, hubName, mode, policyDescription(mode), round, maxOrchestrationRounds, string(agentCatalog), compactMessages(messages), resultContext, userRequest)

	planText, err := uc.sendMessageWithTimeout(ctx, hubService, []map[string]string{
		{"role": "user", "content": plannerPrompt},
	}, emit, agentCallTimeout, &aiCallAuditContext{
		ConversationID: conversationID,
		Round:          round,
		CallID:         rootCallID,
		FromAgent:      "Backend",
		ToAgent:        hubName,
		Label:          fmt.Sprintf("Planning round %d", round),
	})
	if err != nil {
		return orchestrationPlan{}, "", err
	}

	var plan orchestrationPlan
	if err := json.Unmarshal([]byte(extractJSONObject(planText)), &plan); err != nil {
		return orchestrationPlan{}, planText, fmt.Errorf("planner returned invalid JSON")
	}

	plan.Tasks = sanitizeTasks(plan.Tasks, delegates)
	return plan, planText, nil
}

func agentCatalog(agents []entity.Agent) []map[string]string {
	catalog := make([]map[string]string, 0, len(agents))
	for _, agent := range agents {
		config := agentConfig(agent)
		catalog = append(catalog, map[string]string{
			"id":                agent.ID,
			"name":              agent.Name,
			"role":              agent.Role,
			"description":       agent.Description,
			"capabilities":      strings.Join(agentCapabilities(agent), ", "),
			"delegation_policy": agent.DelegationPolicy,
			"max_depth":         fmt.Sprintf("%d", config.MaxDepth),
			"max_child_calls":   fmt.Sprintf("%d", config.MaxChildCalls),
		})
	}
	return catalog
}

func agentCatalogJSON(agents []entity.Agent) string {
	data, err := json.MarshalIndent(agentCatalog(agents), "", "  ")
	if err != nil {
		return "[]"
	}
	return string(data)
}

func filterDelegateAgents(agents []entity.Agent, hub *entity.Agent) []entity.Agent {
	delegates := make([]entity.Agent, 0, len(agents))
	for _, agent := range agents {
		if hub != nil && agent.ID == hub.ID {
			continue
		}
		delegates = append(delegates, agent)
	}
	return delegates
}

func filterCallableAgents(agents []entity.Agent, lineage map[string]bool) []entity.Agent {
	callable := make([]entity.Agent, 0, len(agents))
	for _, agent := range agents {
		if lineage[agent.ID] {
			continue
		}
		callable = append(callable, agent)
	}
	return callable
}

func filterCallableAgentsFor(caller entity.Agent, agents []entity.Agent, lineage map[string]bool, blocked map[string]bool) []entity.Agent {
	config := agentConfig(caller)
	if !config.DelegationEnabled {
		return nil
	}
	allowed := parseCSVSet(caller.AllowedAgentIDs)
	callable := make([]entity.Agent, 0, len(agents))
	for _, agent := range agents {
		if lineage[agent.ID] || blocked[agent.ID] {
			continue
		}
		if len(allowed) > 0 && !allowed[agent.ID] && !allowed[strings.ToLower(agent.Name)] && !allowed[strings.ToLower(agent.Role)] {
			continue
		}
		callable = append(callable, agent)
	}
	return callable
}

func filterAgentsByBlocked(agents []entity.Agent, blocked map[string]bool) []entity.Agent {
	if len(blocked) == 0 {
		return agents
	}
	filtered := make([]entity.Agent, 0, len(agents))
	for _, agent := range agents {
		if blocked[agent.ID] {
			continue
		}
		filtered = append(filtered, agent)
	}
	return filtered
}

func agentConfig(agent entity.Agent) agentExecutionConfig {
	config := agentExecutionConfig{
		MaxDepth:          defaultNestedAgentDepth,
		MaxChildCalls:     defaultChildCallsPerAgent,
		MaxParallelCalls:  defaultParallelCallsPerAgent,
		Timeout:           agentCallTimeout,
		DelegationEnabled: strings.ToLower(strings.TrimSpace(agent.DelegationPolicy)) != "disabled",
	}
	if agent.MaxDepth > 0 {
		config.MaxDepth = minPositive(agent.MaxDepth, maxNestedAgentDepth)
	}
	if agent.MaxChildCalls > 0 {
		config.MaxChildCalls = minPositive(agent.MaxChildCalls, maxChildCallsPerAgent)
	}
	if agent.MaxParallelCalls > 0 {
		config.MaxParallelCalls = minPositive(agent.MaxParallelCalls, maxParallelCallsPerAgent)
	}
	if agent.TimeoutSeconds > 0 {
		config.Timeout = time.Duration(agent.TimeoutSeconds) * time.Second
	}
	return config
}

func minPositive(value int, ceiling int) int {
	if value < 1 {
		return 1
	}
	if ceiling > 0 && value > ceiling {
		return ceiling
	}
	return value
}

func minDuration(value time.Duration, ceiling time.Duration) time.Duration {
	if value <= 0 {
		return ceiling
	}
	if ceiling > 0 && value > ceiling {
		return ceiling
	}
	return value
}

func shouldRunDirectWithoutNestedPlanningLegacy(agent entity.Agent, task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(agent.Role + " " + agent.Name + " " + task.Purpose + " " + task.Prompt))
	if strings.Contains(value, "coder") || strings.Contains(value, "developer") || strings.Contains(value, "frontend") || strings.Contains(value, "implement") {
		return true
	}
	codeHints := []string{"html", "css", "javascript", " js", "landing page", "เขียนโค้ด", "สร้างเว็บ", "หน้าเว็บ"}
	for _, hint := range codeHints {
		if strings.Contains(value, hint) {
			return true
		}
	}
	return false
}

func shouldRunDirectWithoutNestedPlanning(agent entity.Agent, task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(agent.Role + " " + agent.Name + " " + task.Purpose + " " + task.Prompt))
	if strings.Contains(value, "coder") || strings.Contains(value, "developer") || strings.Contains(value, "frontend") || strings.Contains(value, "implement") {
		return true
	}
	codeHints := []string{"html", "css", "javascript", " js", "landing page", "web page", "website", "single-page app"}
	for _, hint := range codeHints {
		if strings.Contains(value, hint) {
			return true
		}
	}
	return false
}

func parseCSVSet(value string) map[string]bool {
	set := map[string]bool{}
	for _, item := range strings.Split(value, ",") {
		item = strings.ToLower(strings.TrimSpace(item))
		if item != "" {
			set[item] = true
		}
	}
	return set
}

func agentCapabilities(agent entity.Agent) []string {
	seen := map[string]bool{}
	capabilities := make([]string, 0, 4)
	add := func(value string) {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" || seen[value] {
			return
		}
		seen[value] = true
		capabilities = append(capabilities, value)
	}
	add(agent.Role)
	for _, item := range strings.Split(agent.Capabilities, ",") {
		add(item)
	}
	return capabilities
}

func sanitizeTasks(tasks []orchestrationTask, agents []entity.Agent) []orchestrationTask {
	return sanitizeTasksWithLimit(tasks, agents, 3, nil)
}

func sanitizeTasksWithLimit(tasks []orchestrationTask, agents []entity.Agent, limit int, blocked map[string]bool) []orchestrationTask {
	valid := make([]orchestrationTask, 0, len(tasks))
	seen := map[string]bool{}
	idSet := map[string]bool{}
	for index, task := range tasks {
		if len(valid) >= limit {
			break
		}
		duplicateKey := task.AgentID + "|" + task.Purpose + "|" + task.Prompt
		if task.AgentID == "" || task.Prompt == "" || seen[duplicateKey] || blocked[task.AgentID] {
			continue
		}
		agent := findAgentByID(agents, task.AgentID)
		if agent == nil {
			continue
		}
		if task.Purpose == "" {
			task.Purpose = "Specialist support"
		}
		if task.ID == "" {
			task.ID = fmt.Sprintf("task_%d", index+1)
		}
		task.ID = sanitizeTaskID(task.ID, index+1)
		if idSet[task.ID] {
			task.ID = fmt.Sprintf("%s_%d", task.ID, index+1)
		}
		if len(task.RequiredCapabilities) > 0 && !agentMatchesCapabilities(*agent, task.RequiredCapabilities) {
			task.Prompt = task.Prompt + "\n\nNote: this task was assigned despite a capability mismatch; explain any limitations clearly."
		}
		seen[duplicateKey] = true
		idSet[task.ID] = true
		valid = append(valid, task)
	}
	for i := range valid {
		valid[i].DependsOn = filterValidDependencies(valid[i].DependsOn, idSet, valid[i].ID)
	}
	return valid
}

func sanitizeTaskID(id string, fallback int) string {
	id = strings.ToLower(strings.TrimSpace(id))
	id = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' {
			return r
		}
		return '_'
	}, id)
	id = strings.Trim(id, "_-")
	if id == "" {
		return fmt.Sprintf("task_%d", fallback)
	}
	if len(id) > 48 {
		return id[:48]
	}
	return id
}

func filterValidDependencies(dependsOn []string, idSet map[string]bool, ownID string) []string {
	filtered := make([]string, 0, len(dependsOn))
	seen := map[string]bool{}
	for _, dependency := range dependsOn {
		dependency = sanitizeTaskID(dependency, 0)
		if dependency == ownID || !idSet[dependency] || seen[dependency] {
			continue
		}
		seen[dependency] = true
		filtered = append(filtered, dependency)
	}
	return filtered
}

func agentMatchesCapabilities(agent entity.Agent, required []string) bool {
	if len(required) == 0 {
		return true
	}
	available := parseCSVSet(strings.Join(agentCapabilities(agent), ","))
	for _, capability := range required {
		capability = strings.ToLower(strings.TrimSpace(capability))
		if capability != "" && !available[capability] {
			return false
		}
	}
	return true
}

func cloneLineage(lineage map[string]bool) map[string]bool {
	cloned := make(map[string]bool, len(lineage)+1)
	for key, value := range lineage {
		cloned[key] = value
	}
	return cloned
}

func directAgentMessages(agent entity.Agent, userRequest string, task orchestrationTask, blackboardSnapshot string) []map[string]string {
	systemPrompt := fmt.Sprintf(
		"You are %s, a specialist agent with role %q. Focus only on the delegated task and return concise, useful findings. Read the shared workspace before answering. If the shared workspace already contains the upstream data needed for your task, use it and do not fetch or scrape the same source again. Only do new research when the task explicitly asks for it or the workspace is clearly missing required facts. Your final result will be written back to the shared workspace.",
		agent.Name,
		agent.Role,
	)
	return []map[string]string{
		{
			"role":    "system",
			"content": systemPrompt,
		},
		{
			"role": "user",
			"content": fmt.Sprintf(
				"Original user request:\n%s\n\nShared workspace:\n%s\n\nDelegated purpose:\n%s\n\nTask:\n%s",
				userRequest,
				blackboardSnapshot,
				task.Purpose,
				task.Prompt,
			),
		},
	}
}

func agentCallPlanMessages(agent entity.Agent, callableAgents []entity.Agent, userRequest string, task orchestrationTask, depth int, blackboardSnapshot string, maxCalls int) []map[string]string {
	if maxCalls < 1 {
		maxCalls = defaultChildCallsPerAgent
	}
	return []map[string]string{
		{
			"role": "system",
			"content": fmt.Sprintf(
				"You are %s, a specialist agent with role %q inside a controlled multi-agent network. Read the shared workspace first. If the shared workspace already contains the upstream data needed for your task, use it and do not fetch or scrape the same source again. You may ask other agents for help only when it materially improves your delegated task and the needed information is not already present.",
				agent.Name,
				agent.Role,
			),
		},
		{
			"role": "user",
			"content": fmt.Sprintf(`Return strict JSON only, with this exact shape:
{
  "answer": "your best partial answer if no helper is needed, or useful context before helper calls",
  "calls": [
    {
      "id": "short stable task id",
      "agent_id": "agent id from catalog",
      "purpose": "short purpose",
      "prompt": "self-contained task for that agent",
      "depends_on": ["helper task ids that must finish first"],
      "required_capabilities": ["capability names from catalog if relevant"]
    }
  ]
}

Rules:
- Use at most %d calls.
- Only choose agent_id values from the catalog.
- Do not call another agent unless it clearly improves the result.
- Do not ask for the same work twice.
- Make every helper prompt self-contained.
- Current depth is %d of %d.

Shared workspace:
%s

Callable agent catalog:
%s

Original user request:
%s

Your delegated purpose:
%s

Your task:
%s`, maxCalls, depth, agentConfig(agent).MaxDepth, blackboardSnapshot, agentCatalogJSON(callableAgents), userRequest, task.Purpose, task.Prompt),
		},
	}
}

func childSynthesisMessages(agent entity.Agent, userRequest string, task orchestrationTask, draftAnswer string, childResults []specialistResult, blackboardSnapshot string) []map[string]string {
	return []map[string]string{
		{
			"role": "system",
			"content": fmt.Sprintf(
				"You are %s, a specialist agent with role %q. Synthesize helper outputs and the shared workspace into your own final specialist result.",
				agent.Name,
				agent.Role,
			),
		},
		{
			"role": "user",
			"content": fmt.Sprintf(
				"Original user request:\n%s\n\nShared workspace:\n%s\n\nYour delegated purpose:\n%s\n\nYour task:\n%s\n\nYour draft answer/context:\n%s\n\nHelper results:\n%s\n\nReturn only your final specialist result. Do not mention internal JSON.",
				userRequest,
				blackboardSnapshot,
				task.Purpose,
				task.Prompt,
				strings.TrimSpace(draftAnswer),
				formatSpecialistResults(childResults),
			),
		},
	}
}

func parseAgentCallPlan(text string) (agentCallPlan, bool) {
	var plan agentCallPlan
	if err := json.Unmarshal([]byte(extractJSONObject(text)), &plan); err != nil {
		return agentCallPlan{}, false
	}
	return plan, true
}

func formatTaskList(tasks []orchestrationTask, agents []entity.Agent) string {
	var builder strings.Builder
	for _, task := range tasks {
		name := task.AgentID
		if agent := findAgentByID(agents, task.AgentID); agent != nil {
			name = agent.Name
		}
		builder.WriteString("- ")
		builder.WriteString(name)
		builder.WriteString(": ")
		builder.WriteString(task.Purpose)
		builder.WriteString("\n")
	}
	return builder.String()
}

func findAgentByID(agents []entity.Agent, id string) *entity.Agent {
	for i := range agents {
		if agents[i].ID == id {
			return &agents[i]
		}
	}
	return nil
}

func dependenciesSatisfied(dependsOn []string, completed map[string]bool) bool {
	for _, dependency := range dependsOn {
		dependency = strings.TrimSpace(dependency)
		if dependency == "" {
			continue
		}
		if !completed[dependency] {
			return false
		}
	}
	return true
}

func dependenciesFinished(dependsOn []string, finished map[string]bool) bool {
	for _, dependency := range dependsOn {
		dependency = strings.TrimSpace(dependency)
		if dependency == "" {
			continue
		}
		if !finished[dependency] {
			return false
		}
	}
	return true
}

func dependencyWarning(dependsOn []string, statusByTaskID map[string]string) string {
	warnings := make([]string, 0, len(dependsOn))
	for _, dependency := range dependsOn {
		dependency = strings.TrimSpace(dependency)
		if dependency == "" {
			continue
		}
		status := strings.ToLower(strings.TrimSpace(statusByTaskID[dependency]))
		if status == "" || status == "done" || status == "completed" {
			continue
		}
		warnings = append(warnings, fmt.Sprintf("%s ended with %s", dependency, status))
	}
	if len(warnings) == 0 {
		return ""
	}
	return strings.Join(warnings, "; ")
}

func shouldSkipAfterDependencyFailure(agent *entity.Agent, task orchestrationTask) bool {
	role := ""
	if agent != nil {
		role = agent.Role
	}
	value := strings.ToLower(strings.TrimSpace(role + " " + task.Purpose + " " + task.Prompt))
	skipHints := []string{
		"review", "reviewer", "qa", "critic", "critique", "verify", "validate", "ตรวจ", "รีวิว", "วิจารณ์", "ตรวจสอบ",
	}
	for _, hint := range skipHints {
		if strings.Contains(value, hint) {
			return true
		}
	}
	return false
}

func skippedDependencyResult(task orchestrationTask, agent *entity.Agent, warning string) specialistResult {
	agentID := task.AgentID
	agentName := task.AgentID
	role := "agent"
	if agent != nil {
		agentID = agent.ID
		agentName = agent.Name
		role = agent.Role
	}
	return specialistResult{
		AgentID:   agentID,
		AgentName: agentName,
		Role:      role,
		Purpose:   task.Purpose,
		Content:   "Skipped because a required upstream task failed: " + warning,
		TaskID:    task.ID,
		Status:    "skipped",
	}
}

func findFirstAgentByRole(agents []entity.Agent, roles ...string) *entity.Agent {
	roleSet := make(map[string]bool, len(roles))
	for _, role := range roles {
		roleSet[strings.ToLower(strings.TrimSpace(role))] = true
	}
	for i := range agents {
		if roleSet[strings.ToLower(strings.TrimSpace(agents[i].Role))] {
			return &agents[i]
		}
	}
	if len(agents) == 0 {
		return nil
	}
	return &agents[0]
}

func selectVotingAgents(agents []entity.Agent, limit int) []entity.Agent {
	if limit < 1 {
		limit = 1
	}
	selected := make([]entity.Agent, 0, limit)
	seenRoles := map[string]bool{}
	for _, agent := range agents {
		role := strings.ToLower(strings.TrimSpace(agent.Role))
		if role == "" {
			role = "general"
		}
		if seenRoles[role] {
			continue
		}
		selected = append(selected, agent)
		seenRoles[role] = true
		if len(selected) >= limit {
			return selected
		}
	}
	for _, agent := range agents {
		if len(selected) >= limit {
			break
		}
		if findAgentByID(selected, agent.ID) == nil {
			selected = append(selected, agent)
		}
	}
	return selected
}

func policyDescription(mode orchestrationMode) string {
	switch mode {
	case orchestrationModeParallel:
		return "Hub plans specialist tasks, runs useful branches in parallel, and merges the results."
	case orchestrationModePipeline:
		return "Hub plans specialist tasks, then runs them one-by-one so later agents read earlier results from the shared workspace."
	case orchestrationModeDebate:
		return "A primary agent drafts, a critic reviews, the primary revises, and the critic checks again."
	case orchestrationModeVoting:
		return "Several agents answer independently, then the hub compares the votes and selects the best final answer."
	default:
		return "Hub chooses the smallest useful workflow automatically, including parallel and nested calls when helpful."
	}
}

func lastUserMessage(messages []map[string]string) string {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i]["role"] == "user" {
			return messages[i]["content"]
		}
	}
	return ""
}

func compactMessages(messages []map[string]string) string {
	var builder strings.Builder
	start := 0
	if len(messages) > 8 {
		start = len(messages) - 8
	}
	for _, msg := range messages[start:] {
		role := msg["role"]
		if role == "" {
			role = "user"
		}
		builder.WriteString(role)
		builder.WriteString(": ")
		builder.WriteString(msg["content"])
		builder.WriteString("\n")
	}
	return builder.String()
}

func extractJSONObject(text string) string {
	start := strings.Index(text, "{")
	end := strings.LastIndex(text, "}")
	if start == -1 || end == -1 || end <= start {
		return text
	}
	return text[start : end+1]
}

func formatPlanSummary(plan orchestrationPlan, agents []entity.Agent, round int) string {
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("### Orchestration Plan - Round %d\n\n", round))
	for _, task := range plan.Tasks {
		name := task.AgentID
		if agent := findAgentByID(agents, task.AgentID); agent != nil {
			name = agent.Name
		}
		builder.WriteString("- **")
		builder.WriteString(name)
		builder.WriteString("**: ")
		builder.WriteString(task.Purpose)
		builder.WriteString("\n")
	}
	return builder.String()
}

func formatSpecialistResults(results []specialistResult) string {
	var builder strings.Builder
	for _, result := range results {
		builder.WriteString("## ")
		builder.WriteString(result.AgentName)
		builder.WriteString(" (")
		builder.WriteString(result.Role)
		builder.WriteString(")\n")
		if result.CallID != "" {
			builder.WriteString("Call ID: ")
			builder.WriteString(result.CallID)
			builder.WriteString("\n")
		}
		builder.WriteString("Purpose: ")
		builder.WriteString(result.Purpose)
		builder.WriteString("\nResult:\n")
		builder.WriteString(result.Content)
		if result.Score > 0 {
			builder.WriteString("\nScore: ")
			builder.WriteString(fmt.Sprintf("%.2f", result.Score))
			if result.Evaluation != "" {
				builder.WriteString(" - ")
				builder.WriteString(result.Evaluation)
			}
		}
		builder.WriteString("\n\n")
	}
	return builder.String()
}

func formatHandoffDetail(userRequest string, task orchestrationTask, blackboardSnapshot string) string {
	var builder strings.Builder
	if strings.TrimSpace(userRequest) != "" {
		builder.WriteString("Original user request:\n")
		builder.WriteString(strings.TrimSpace(userRequest))
	}
	if strings.TrimSpace(blackboardSnapshot) != "" {
		if builder.Len() > 0 {
			builder.WriteString("\n\n")
		}
		builder.WriteString("Shared workspace:\n")
		builder.WriteString(strings.TrimSpace(blackboardSnapshot))
	}
	if strings.TrimSpace(task.Purpose) != "" {
		if builder.Len() > 0 {
			builder.WriteString("\n\n")
		}
		builder.WriteString("Delegated purpose:\n")
		builder.WriteString(strings.TrimSpace(task.Purpose))
	}
	if strings.TrimSpace(task.Prompt) != "" {
		if builder.Len() > 0 {
			builder.WriteString("\n\n")
		}
		builder.WriteString("Task:\n")
		builder.WriteString(strings.TrimSpace(task.Prompt))
	}
	return builder.String()
}

func (uc *ChatUseCase) scoreSpecialistResults(ctx context.Context, hubService service.AIService, userRequest string, results []specialistResult, blackboardSnapshot string, conversationID string, emit OrchestrationEmitter, rootCallID string, hubName string) []resultScore {
	if hubService == nil || len(results) == 0 {
		return heuristicScores(results)
	}
	prompt := fmt.Sprintf(`Score each specialist result for usefulness, correctness, completeness, and relevance to the user request.
Return strict JSON only:
{
  "scores": [
    { "call_id": "call id", "agent_name": "agent name", "score": 0.0, "reason": "short reason" }
  ]
}

Rules:
- score must be between 0 and 1.
- Include every call_id exactly once.
- Be strict: errors, vague answers, and non-answers score low.

User request:
%s

Shared workspace:
%s

Specialist results:
%s`, userRequest, blackboardSnapshot, formatSpecialistResults(results))

	output, err := uc.sendMessageWithTimeout(ctx, hubService, []map[string]string{{"role": "user", "content": prompt}}, emit, 45*time.Second, &aiCallAuditContext{
		ConversationID: conversationID,
		Round:          0,
		CallID:         rootCallID,
		FromAgent:      "Backend",
		ToAgent:        hubName,
		Label:          "Evaluation scoring",
	})
	if err != nil {
		return heuristicScores(results)
	}
	var parsed scoreSheet
	if err := json.Unmarshal([]byte(extractJSONObject(output)), &parsed); err != nil || len(parsed.Scores) == 0 {
		return heuristicScores(results)
	}
	return sanitizeScores(parsed.Scores, results)
}

func heuristicScores(results []specialistResult) []resultScore {
	scores := make([]resultScore, 0, len(results))
	for _, result := range results {
		score := 0.55
		content := strings.ToLower(strings.TrimSpace(result.Content))
		if content == "" || strings.Contains(content, "agent error:") || strings.Contains(content, "agent unavailable:") {
			score = 0.1
		} else if len([]rune(content)) > 700 {
			score = 0.72
		} else if len([]rune(content)) > 250 {
			score = 0.64
		}
		scores = append(scores, resultScore{
			CallID:    result.CallID,
			AgentName: result.AgentName,
			Score:     score,
			Reason:    "fallback heuristic score",
		})
	}
	return scores
}

func sanitizeScores(scores []resultScore, results []specialistResult) []resultScore {
	resultByCallID := map[string]specialistResult{}
	for _, result := range results {
		resultByCallID[result.CallID] = result
	}
	seen := map[string]bool{}
	sanitized := make([]resultScore, 0, len(results))
	for _, score := range scores {
		result, ok := resultByCallID[score.CallID]
		if !ok || seen[score.CallID] {
			continue
		}
		if score.Score < 0 {
			score.Score = 0
		}
		if score.Score > 1 {
			score.Score = 1
		}
		if score.AgentName == "" {
			score.AgentName = result.AgentName
		}
		if strings.TrimSpace(score.Reason) == "" {
			score.Reason = "No reason provided."
		}
		seen[score.CallID] = true
		sanitized = append(sanitized, score)
	}
	if len(sanitized) < len(results) {
		for _, fallback := range heuristicScores(results) {
			if !seen[fallback.CallID] {
				sanitized = append(sanitized, fallback)
			}
		}
	}
	return sanitized
}

func applyScoresToResults(results []specialistResult, scores []resultScore) {
	scoreByCallID := map[string]resultScore{}
	for _, score := range scores {
		scoreByCallID[score.CallID] = score
	}
	for i := range results {
		if score, ok := scoreByCallID[results[i].CallID]; ok {
			results[i].Score = score.Score
			results[i].Evaluation = score.Reason
		}
	}
}

func formatScoreSheet(scores []resultScore) string {
	if len(scores) == 0 {
		return "No scores."
	}
	var builder strings.Builder
	for _, score := range scores {
		builder.WriteString("- ")
		builder.WriteString(score.AgentName)
		builder.WriteString(" (")
		builder.WriteString(score.CallID)
		builder.WriteString("): ")
		builder.WriteString(fmt.Sprintf("%.2f", score.Score))
		if score.Reason != "" {
			builder.WriteString(" - ")
			builder.WriteString(score.Reason)
		}
		builder.WriteString("\n")
	}
	return builder.String()
}

func formatBlackboardSnapshot(entries []blackboardEntry) string {
	if len(entries) == 0 {
		return "Empty."
	}

	start := 0
	if len(entries) > 8 {
		start = len(entries) - 8
	}

	var builder strings.Builder
	for _, entry := range entries[start:] {
		builder.WriteString("- ")
		if entry.AgentName != "" {
			builder.WriteString(entry.AgentName)
		} else {
			builder.WriteString(entry.Key)
		}
		if entry.Label != "" {
			builder.WriteString(" / ")
			builder.WriteString(entry.Label)
		}
		if entry.Status != "" {
			builder.WriteString(" [")
			builder.WriteString(entry.Status)
			builder.WriteString("]")
		}
		builder.WriteString(":\n")
		builder.WriteString(truncateRunes(entry.Content, blackboardPromptEntryLimit))
		builder.WriteString("\n")
	}
	return truncateRunes(builder.String(), blackboardPromptTotalLimit)
}

func blackboardKey(agentName string, purpose string, callID string) string {
	seed := strings.TrimSpace(agentName + " " + purpose)
	seed = strings.ToLower(seed)
	seed = strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		return '_'
	}, seed)
	seed = strings.Trim(seed, "_")
	if seed == "" {
		seed = "agent_result"
	}
	if len(seed) > 48 {
		seed = seed[:48]
	}
	if callID != "" {
		shortID := callID
		if len(shortID) > 8 {
			shortID = shortID[:8]
		}
		return seed + "_" + shortID
	}
	return seed
}

func compactBlackboardContent(text string) string {
	return truncateRunes(strings.TrimSpace(text), 50000)
}

func inferBlackboardCategory(role string, label string) string {
	value := strings.ToLower(role + " " + label)
	switch {
	case strings.Contains(value, "research"):
		return "research_notes"
	case strings.Contains(value, "review") || strings.Contains(value, "critique") || strings.Contains(value, "qa"):
		return "review_findings"
	case strings.Contains(value, "code") || strings.Contains(value, "coder") || strings.Contains(value, "implement"):
		return "implementation_plan"
	case strings.Contains(value, "score") || strings.Contains(value, "evaluation"):
		return "evaluation"
	case strings.Contains(value, "synthesis") || strings.Contains(value, "final"):
		return "final_synthesis"
	default:
		return "agent_result"
	}
}

func truncateRunes(text string, maxRunes int) string {
	runes := []rune(strings.TrimSpace(text))
	if maxRunes <= 0 || len(runes) <= maxRunes {
		return string(runes)
	}
	return string(runes[:maxRunes]) + "..."
}

func compactSpecialistResults(results []specialistResult) []specialistResult {
	compacted := make([]specialistResult, 0, len(results))
	for _, result := range results {
		if result.AgentName == "" {
			continue
		}
		compacted = append(compacted, result)
	}
	return compacted
}

func emitToolProgress(emit OrchestrationEmitter, emoji string, label string) {
	if emit == nil {
		return
	}
	_ = emit("hermes.tool.progress", map[string]string{
		"emoji": emoji,
		"label": label,
	})
}

func emitReasoning(emit OrchestrationEmitter, delta string) {
	if emit == nil || delta == "" {
		return
	}
	_ = emit("response.reasoning.delta", map[string]string{
		"delta": delta,
	})
}

func (uc *ChatUseCase) recordBlackboardEntry(conversationID string, emit OrchestrationEmitter, runtime *orchestrationRuntime, round int, callID string, agentName string, role string, key string, label string, content string, status string) {
	content = compactBlackboardContent(content)
	if runtime == nil || content == "" {
		return
	}
	if status == "" {
		status = "done"
	}
	if key == "" {
		key = blackboardKey(agentName, label, callID)
	}
	now := time.Now()
	entry := blackboardEntry{
		ID:        uuid.New().String(),
		CallID:    callID,
		Round:     round,
		AgentName: agentName,
		Role:      role,
		Category:  inferBlackboardCategory(role, label),
		Key:       key,
		Label:     label,
		Content:   content,
		Status:    status,
		Metadata: map[string]string{
			"role":  role,
			"label": label,
		},
		Timestamp: now.Format(time.RFC3339Nano),
	}
	entry.Metadata["category"] = entry.Category

	runtime.addBlackboardEntry(entry)
	if emit != nil {
		_ = emit("hermes.blackboard.entry", entry)
	}
	uc.persistBlackboardEntry(conversationID, entry, now)
}

func (uc *ChatUseCase) persistBlackboardEntry(conversationID string, entry blackboardEntry, timestamp time.Time) {
	if uc.taskRepo == nil || conversationID == "" {
		return
	}
	metadataBytes, _ := json.Marshal(entry.Metadata)
	if len(metadataBytes) == 0 || string(metadataBytes) == "null" {
		metadataBytes = []byte("{}")
	}
	task := &entity.Task{
		ID:             entry.ID,
		ConversationID: conversationID,
		CallID:         entry.CallID,
		Round:          entry.Round,
		Kind:           "blackboard",
		Status:         entry.Status,
		FromAgent:      entry.AgentName,
		ToRole:         entry.Role,
		Label:          entry.Label,
		Detail:         entry.Content,
		Metadata:       string(metadataBytes),
		CreatedAt:      timestamp,
		UpdatedAt:      timestamp,
		CompletedAt:    &timestamp,
	}
	_ = uc.taskRepo.CreateTask(task)
}

func (uc *ChatUseCase) emitMonitorCallEvent(conversationID string, emit OrchestrationEmitter, round int, kind string, status string, callID string, parentCallID string, fromAgent string, toAgent string, toRole string, label string, detail string) {
	now := time.Now()
	if callID == "" {
		callID = uuid.New().String()
	}
	fullDetail := strings.TrimSpace(detail)
	previewDetail := truncateForMonitor(fullDetail)
	event := monitorEvent{
		ID:           uuid.New().String(),
		CallID:       callID,
		ParentCallID: parentCallID,
		Kind:         kind,
		Status:       status,
		Round:        round,
		FromAgent:    fromAgent,
		ToAgent:      toAgent,
		ToRole:       toRole,
		Label:        label,
		Detail:       previewDetail,
		Timestamp:    now.Format(time.RFC3339Nano),
	}
	if fullDetail != "" && fullDetail != previewDetail {
		event.FullDetail = fullDetail
	}
	if emit != nil {
		_ = emit("hermes.orchestration.event", event)
	}
	uc.persistMonitorEvent(conversationID, round, event, now)
}

func (uc *ChatUseCase) persistMonitorEvent(conversationID string, round int, event monitorEvent, timestamp time.Time) {
	if uc.taskRepo == nil || conversationID == "" {
		return
	}
	metadata := "{}"
	if event.FullDetail != "" {
		metadataBytes, _ := json.Marshal(map[string]string{"full_detail": event.FullDetail})
		if len(metadataBytes) > 0 {
			metadata = string(metadataBytes)
		}
	}
	task := &entity.Task{
		ID:             event.ID,
		ConversationID: conversationID,
		CallID:         event.CallID,
		ParentCallID:   event.ParentCallID,
		Round:          round,
		Kind:           event.Kind,
		Status:         event.Status,
		FromAgent:      event.FromAgent,
		ToAgent:        event.ToAgent,
		ToRole:         event.ToRole,
		Label:          event.Label,
		Detail:         event.Detail,
		Metadata:       metadata,
		CreatedAt:      timestamp,
		UpdatedAt:      timestamp,
	}
	if event.Status != "running" {
		task.CompletedAt = &timestamp
	}
	_ = uc.taskRepo.CreateTask(task)
}

func (uc *ChatUseCase) emitAIRequestEvent(emit OrchestrationEmitter, aiService service.AIService, messages []map[string]string, audit *aiCallAuditContext, stream bool) {
	if audit == nil {
		return
	}
	attempt := audit.Attempt
	if attempt < 1 {
		attempt = 1
	}
	request := any(map[string]any{
		"messages": messages,
		"stream":   stream,
		"note":     "AI service does not expose HTTP request debug metadata.",
	})
	if debugger, ok := aiService.(service.RequestDebuggableAIService); ok {
		request = debugger.DebugRequest(messages, stream)
	}
	payload := map[string]any{
		"label":   audit.Label,
		"attempt": attempt,
		"request": request,
	}
	uc.emitMonitorCallEvent(
		audit.ConversationID,
		emit,
		audit.Round,
		"request",
		"sent",
		audit.CallID,
		audit.ParentCallID,
		audit.FromAgent,
		audit.ToAgent,
		audit.ToRole,
		"Request: "+audit.Label,
		mustPrettyJSON(payload),
	)
}

func (uc *ChatUseCase) emitAIResponseEvent(emit OrchestrationEmitter, output string, err error, trace service.AITrace, audit *aiCallAuditContext) {
	if audit == nil {
		return
	}
	attempt := audit.Attempt
	if attempt < 1 {
		attempt = 1
	}
	status := "done"
	payload := map[string]any{
		"label":       audit.Label,
		"attempt":     attempt,
		"duration_ms": trace.DurationMS,
		"output":      output,
	}
	if trace.Response != nil {
		payload["http_response"] = trace.Response
	}
	if trace.Error != "" {
		payload["trace_error"] = trace.Error
	}
	if err != nil {
		status = "error"
		payload["error"] = err.Error()
	}
	uc.emitMonitorCallEvent(
		audit.ConversationID,
		emit,
		audit.Round,
		"response",
		status,
		audit.CallID,
		audit.ParentCallID,
		audit.ToAgent,
		audit.FromAgent,
		"",
		"Response: "+audit.Label,
		mustPrettyJSON(payload),
	)
}

func mustPrettyJSON(value any) string {
	data, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return fmt.Sprintf("%v", value)
	}
	return string(data)
}

func displayHubName(hub *entity.Agent) string {
	if hub == nil || hub.Name == "" {
		return "Hub"
	}
	return hub.Name
}

func truncateForMonitor(text string) string {
	text = strings.TrimSpace(text)
	const maxRunes = 360
	runes := []rune(text)
	if len(runes) <= maxRunes {
		return text
	}
	return string(runes[:maxRunes]) + "..."
}

func agentEmoji(role string) string {
	switch strings.ToLower(role) {
	case "coder", "code", "developer":
		return "💻"
	case "researcher", "research":
		return "🔎"
	case "writer":
		return "✍️"
	case "reviewer", "qa":
		return "🧪"
	default:
		return "⚙️"
	}
}
