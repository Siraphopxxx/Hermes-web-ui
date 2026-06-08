package usecase

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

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

type agentArtifact struct {
	ID            string `json:"id,omitempty"`
	Path          string `json:"path,omitempty"`
	Type          string `json:"type,omitempty"`
	Purpose       string `json:"purpose,omitempty"`
	Content       string `json:"content,omitempty"`
	ContentBase64 string `json:"content_base64,omitempty"`
	Encoding      string `json:"encoding,omitempty"`
	Preview       string `json:"preview,omitempty"`
	HowToRun      string `json:"how_to_run,omitempty"`
	DownloadURL   string `json:"download_url,omitempty"`
	MIMEType      string `json:"mime_type,omitempty"`
	SizeBytes     int64  `json:"size_bytes,omitempty"`
	Checksum      string `json:"checksum_sha256,omitempty"`
	SourcePath    string `json:"source_path,omitempty"`
}

type normalizedAgentOutput struct {
	Status           string
	Summary          string
	ArtifactStrategy string
	DataKind         string
	DataRecords      int
	DataSamples      []string
	Artifacts        []agentArtifact
	Errors           []string
	Warnings         []string
	NextSteps        []string
	Structured       bool
	OriginalText     string
	HasFileBodies    bool
}

type deliveryIntent struct {
	Artifact bool
	Data     bool
	Review   bool
	Debug    bool
	Analysis bool
}

type artifactDeliveryPlan struct {
	WantsArtifact bool
	Strategy      string
	Kind          string
	DefaultFiles  []string
	Rules         []string
}

type agentOutputAssessment struct {
	Status   string
	Summary  string
	Warnings []string
	Errors   []string
}

type outputQualityContext struct {
	Agent   entity.Agent
	Task    orchestrationTask
	Output  normalizedAgentOutput
	Content string
}

type qualityRuleResult struct {
	Status   string
	Warnings []string
	Errors   []string
}

type outputQualityRule struct {
	Name     string
	Applies  func(outputQualityContext) bool
	Evaluate func(outputQualityContext) qualityRuleResult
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

type dagTaskState struct {
	ID          string   `json:"id"`
	CallID      string   `json:"call_id,omitempty"`
	ParentID    string   `json:"parent_call_id,omitempty"`
	Round       int      `json:"round,omitempty"`
	Depth       int      `json:"depth,omitempty"`
	AgentID     string   `json:"agent_id,omitempty"`
	AgentName   string   `json:"agent_name,omitempty"`
	Role        string   `json:"role,omitempty"`
	Purpose     string   `json:"purpose,omitempty"`
	Status      string   `json:"status"`
	Attempt     int      `json:"attempt"`
	MaxAttempts int      `json:"max_attempts"`
	DependsOn   []string `json:"depends_on,omitempty"`
	Signature   string   `json:"signature,omitempty"`
	LastError   string   `json:"last_error,omitempty"`
	UpdatedAt   string   `json:"updated_at"`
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

type providerOutputError struct {
	Message string
}

func (e providerOutputError) Error() string {
	return e.Message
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
	maxDAGTaskAttempts           = 2
	agentCallRetries             = 1
	agentCallTimeout             = 90 * time.Second
	agentCallPlanningTimeout     = 30 * time.Second
	largeAgentPayloadWarnTokens  = 30000
	defaultAgentCallsPerMinute   = 12
	defaultAgentCallsPerDay      = 240
	defaultAgentTokensPerDay     = 200000
	blackboardPromptEntryLimit   = 50000
	blackboardPromptTotalLimit   = 120000
	chatArtifactContentLimit     = 60000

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
	dagMu           sync.RWMutex
	dagStates       map[string]dagTaskState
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

func (r *orchestrationRuntime) clearFailedAgent(agentID string) {
	if r == nil || strings.TrimSpace(agentID) == "" {
		return
	}
	r.failedAgentMu.Lock()
	defer r.failedAgentMu.Unlock()
	delete(r.failedAgentIDs, agentID)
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

func (r *orchestrationRuntime) upsertDAGTaskState(state dagTaskState) {
	if r == nil || strings.TrimSpace(state.ID) == "" {
		return
	}
	if state.UpdatedAt == "" {
		state.UpdatedAt = time.Now().Format(time.RFC3339Nano)
	}
	r.dagMu.Lock()
	defer r.dagMu.Unlock()
	if r.dagStates == nil {
		r.dagStates = map[string]dagTaskState{}
	}
	if existing, ok := r.dagStates[state.ID]; ok {
		if state.CallID == "" {
			state.CallID = existing.CallID
		}
		if state.ParentID == "" {
			state.ParentID = existing.ParentID
		}
		if state.Round == 0 {
			state.Round = existing.Round
		}
		if state.Depth == 0 {
			state.Depth = existing.Depth
		}
		if state.AgentID == "" {
			state.AgentID = existing.AgentID
		}
		if state.AgentName == "" {
			state.AgentName = existing.AgentName
		}
		if state.Role == "" {
			state.Role = existing.Role
		}
		if state.Purpose == "" {
			state.Purpose = existing.Purpose
		}
		if state.Attempt == 0 {
			state.Attempt = existing.Attempt
		}
		if state.MaxAttempts == 0 {
			state.MaxAttempts = existing.MaxAttempts
		}
		if len(state.DependsOn) == 0 {
			state.DependsOn = existing.DependsOn
		}
		if state.Signature == "" {
			state.Signature = existing.Signature
		}
	}
	r.dagStates[state.ID] = state
}

func (r *orchestrationRuntime) dagTaskState(id string) (dagTaskState, bool) {
	if r == nil {
		return dagTaskState{}, false
	}
	r.dagMu.RLock()
	defer r.dagMu.RUnlock()
	state, ok := r.dagStates[id]
	return state, ok
}

func (r *orchestrationRuntime) snapshotDAGStates() []dagTaskState {
	if r == nil {
		return nil
	}
	r.dagMu.RLock()
	defer r.dagMu.RUnlock()
	states := make([]dagTaskState, 0, len(r.dagStates))
	for _, state := range r.dagStates {
		states = append(states, state)
	}
	sort.Slice(states, func(i, j int) bool {
		return states[i].ID < states[j].ID
	})
	return states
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
	return uc.orchestrateMessageWithJobTimeout(ctx, conversationID, agentID, mode, messages, emit, streamFinal, jobID, 0)
}

func (uc *ChatUseCase) orchestrateMessageWithJobTimeout(ctx context.Context, conversationID string, agentID string, mode orchestrationMode, messages []map[string]string, emit OrchestrationEmitter, streamFinal bool, jobID string, callTimeout time.Duration) (finalAnswer string, finalErr error) {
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
	hubTimeout := agentCallTimeout
	if hub != nil {
		hubTimeout = agentConfig(*hub).Timeout
	}
	if callTimeout > hubTimeout {
		hubTimeout = callTimeout
	}
	rootCallID := jobID
	var inlineJob *entity.OrchestrationJob
	if rootCallID == "" {
		rootCallID = uuid.New().String()
		if uc.orchestrationRepo != nil && conversationID != "" {
			requestJSON, err := marshalJobRequest(agentID, string(mode), messages, 0)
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
	uc.hydrateRuntimeBlackboard(conversationID, runtime)
	if len(delegates) == 0 {
		emitToolProgress(emit, "🧭", "No specialist agents registered, answering directly")
		uc.emitMonitorCallEvent(conversationID, emit, 0, "fallback", "skipped", rootCallID, "", hubName, "", "", "No specialist agents", "Answering directly because no non-hub agents are registered.")
		return uc.answerDirectHubFallback(runtime.context(), conversationID, rootCallID, hubName, "Direct hub fallback", messages, hubService, emit, streamFinal, runtime, hubTimeout, aiCallAuditContext{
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

			plan, planText, err := uc.buildOrchestrationPlan(runtime.context(), hubService, hub, availableDelegates, userRequest, planHistory, results, round, mode, conversationID, emit, rootCallID, hubName, hubTimeout)
			if err != nil || len(plan.Tasks) == 0 {
				if err != nil {
					emitToolProgress(emit, "⚠️", "Planner fallback: "+err.Error())
					uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "error", rootCallID, "", hubName, "", "", "Planner fallback", err.Error())
					if len(results) == 0 {
						return uc.answerDirectHubFallback(runtime.context(), conversationID, rootCallID, hubName, "Planner fallback answer", messages, hubService, emit, streamFinal, runtime, hubTimeout, aiCallAuditContext{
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
			if shouldFinishWithDeterministicDelivery(userRequest, results) {
				uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "skipped", rootCallID, "", hubName, "", "", "Goal satisfied by completed deliverables", "Specialists returned usable deliverables for the user request, so the backend will avoid extra planning rounds.")
				break
			}
			if shouldStopAfterArtifactUploadFailure(userRequest, results) {
				uc.emitMonitorCallEvent(conversationID, emit, round, "planning", "skipped", rootCallID, "", hubName, "", "", "Artifact upload failed; delivering partial result", "A specialist created useful project/file metadata but the backend artifact upload failed. The backend will avoid another expensive planning round and return the concrete failure details.")
				break
			}

			planHistory = append(messages, map[string]string{
				"role":    "assistant",
				"content": "Specialist results so far:\n" + formatSpecialistResultsForSynthesis(results),
			})
		}
	}

	if err := runtime.stopError(); err != nil {
		return "", err
	}
	if len(results) == 0 {
		uc.emitMonitorCallEvent(conversationID, emit, 0, "fallback", "skipped", rootCallID, "", hubName, "", "", "No usable specialist results", "Answering directly with the hub.")
		return uc.answerDirectHubFallback(runtime.context(), conversationID, rootCallID, hubName, "No usable specialist results answer", messages, hubService, emit, streamFinal, runtime, hubTimeout, aiCallAuditContext{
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
	if deterministicAnswer := deterministicDeliveryFinalAnswer(userRequest, results); deterministicAnswer != "" {
		deterministicAnswer = uc.appendStoredArtifactContents(deterministicAnswer, conversationID, userRequest, results)
		emitToolProgress(emit, "done", "Final answer ready from completed deliverables")
		if streamFinal {
			emitAssistantTextDeltas(emit, deterministicAnswer)
			emitAssistantCompleted(emit)
		}
		uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "final_delivery_answer", "Final delivery answer", deterministicAnswer, "done", skipArtifactPersistMetadata())
		uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "done", rootCallID, "", hubName, "", "", "Final answer ready without extra Hub call", deterministicAnswer)
		return deterministicAnswer, nil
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
			"content": strings.TrimSpace("You are the hub orchestrator. Synthesize specialist outputs into one clear final answer for the user. Do not browse, scrape, run terminal/code tools, or perform new specialist work during synthesis; use only the provided specialist outputs, shared workspace, and conversation context. Preserve useful artifact paths, manifests, and returned code/file contents from specialists. Do not mention internal JSON unless it is part of an artifact/result the user needs. Answer in the user's language.\n\n" + formatFinalSynthesisArtifactGuidance(userRequest)),
		},
		{
			"role": "user",
			"content": fmt.Sprintf(
				"Orchestration policy:\n%s - %s\n\nOriginal user request:\n%s\n\nPlanner/policy transcript:\n%s\n\nShared workspace:\n%s\n\nEvaluation scores:\n%s\n\nSpecialist results:\n%s\n\nFor voting policy, explicitly compare the independent answers and choose the strongest final answer. For debate policy, resolve the critique and revision into a clear final response.",
				mode,
				policyDescription(mode),
				userRequest,
				plannerTranscript,
				formatBlackboardSummary(runtime.snapshotBlackboard()),
				scoreSummary,
				formatSpecialistResultsForSynthesis(results),
			),
		},
	}

	finalAnswer, err = uc.answerWithHubTimeout(runtime.context(), hubService, finalMessages, emit, streamFinal, hubTimeout, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          0,
		CallID:         rootCallID,
		FromAgent:      "Backend",
		ToAgent:        hubName,
		Label:          "Final synthesis",
	})
	if err != nil {
		uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "error", rootCallID, "", hubName, "", "", "Synthesis failed", err.Error())
		fallbackAnswer := fallbackFinalAnswer(userRequest, results, err)
		fallbackAnswer = uc.appendStoredArtifactContents(fallbackAnswer, conversationID, userRequest, results)
		if strings.TrimSpace(fallbackAnswer) != "" {
			if streamFinal {
				emitAssistantTextDeltas(emit, fallbackAnswer)
				emitAssistantCompleted(emit)
			}
			uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "final_synthesis_fallback", "Final synthesis fallback", fallbackAnswer, "warning", skipArtifactPersistMetadata())
			uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "done", rootCallID, "", hubName, "", "", "Final answer ready from specialist results", fallbackAnswer)
			return fallbackAnswer, nil
		}
		return "", err
	}
	deliveryResults := results
	finalArtifactAnswer := enrichArtifactOutput(finalAnswer, userRequest)
	finalArtifactResult := specialistResult{
		AgentID:   rootCallID,
		AgentName: hubName,
		Role:      "orchestrator",
		Purpose:   "Final requested artifact",
		Content:   finalArtifactAnswer,
		CallID:    rootCallID,
		Status:    normalizeAgentOutput(finalArtifactAnswer).Status,
	}
	if finalArtifactAnswerHasInlineArtifact(finalArtifactAnswer, userRequest) {
		deliveryResults = append(deliveryResults, finalArtifactResult)
	}
	if finalSynthesisArtifactAnswerShouldPersist(finalAnswer, finalArtifactAnswer, userRequest) || finalAnswerLooksLikeArtifactEnvelope(finalAnswer, userRequest) {
		uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "final_synthesis_artifact", "Final requested artifact", finalArtifactAnswer, "done", skipArtifactPersistUnlessInlineContent(finalArtifactAnswer))
	}
	if finalAnswerLooksLikeArtifactEnvelope(finalAnswer, userRequest) {
		finalAnswer = fallbackFinalAnswer(userRequest, []specialistResult{finalArtifactResult}, nil)
	}
	streamedFinalAnswer := strings.TrimSpace(finalAnswer)
	finalAnswer = appendIntentAwareDelivery(finalAnswer, userRequest, deliveryResults)
	finalAnswer = uc.appendStoredArtifactContents(finalAnswer, conversationID, userRequest, deliveryResults)
	if streamFinal && finalAnswer != streamedFinalAnswer {
		delta := strings.TrimPrefix(finalAnswer, streamedFinalAnswer)
		if delta == finalAnswer {
			delta = "\n\n" + formatIntentDeliveryAppendix(userRequest, results)
		}
		emitAssistantTextDeltas(emit, delta)
		emitAssistantCompleted(emit)
	}
	uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "final_synthesis", "Final synthesis", finalAnswer, "done", skipArtifactPersistUnlessInlineContent(finalAnswer))
	uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "done", rootCallID, "", hubName, "", "", "Final answer ready", finalAnswer)
	return finalAnswer, nil
}

func (uc *ChatUseCase) runSpecialistTasks(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, hubName string, delegates []entity.Agent, userRequest string, tasks []orchestrationTask, runtime *orchestrationRuntime) []specialistResult {
	return uc.runParallelAgentTasks(conversationID, emit, round, parentCallID, hubName, delegates, userRequest, tasks, 1, map[string]bool{}, runtime, maxParallelHubCalls)
}

func (uc *ChatUseCase) answerDirectHubFallback(ctx context.Context, conversationID string, rootCallID string, hubName string, label string, messages []map[string]string, hubService service.AIService, emit OrchestrationEmitter, streamFinal bool, runtime *orchestrationRuntime, timeout time.Duration, audit aiCallAuditContext) (string, error) {
	userRequest := lastUserMessage(messages)
	fallbackMessages := uc.withDirectHubArtifactGuidance(messages, conversationID, rootCallID, audit.Round)
	rawAnswer, err := uc.answerWithHubTimeout(ctx, hubService, fallbackMessages, emit, false, timeout, audit)
	if err != nil {
		return "", err
	}
	rawAnswer = enrichArtifactOutput(rawAnswer, userRequest)
	result := specialistResult{
		AgentID:   audit.ToAgent,
		AgentName: hubName,
		Role:      "orchestrator",
		Purpose:   label,
		Content:   rawAnswer,
		CallID:    rootCallID,
		Status:    normalizeAgentOutput(rawAnswer).Status,
	}
	if result.Status == "" {
		result.Status = "done"
	}
	if runtime != nil && strings.TrimSpace(conversationID) != "" {
		uc.recordBlackboardEntry(conversationID, emit, runtime, audit.Round, rootCallID, hubName, "orchestrator", "direct_hub_answer", label, rawAnswer, result.Status)
	}

	finalAnswer := strings.TrimSpace(rawAnswer)
	if shouldFinishWithDeterministicDelivery(userRequest, []specialistResult{result}) {
		finalAnswer = fallbackFinalAnswer(userRequest, []specialistResult{result}, nil)
		finalAnswer = uc.appendStoredArtifactContents(finalAnswer, conversationID, userRequest, []specialistResult{result})
	}
	if streamFinal {
		emitAssistantTextDeltas(emit, finalAnswer)
		emitAssistantCompleted(emit)
	}
	if runtime != nil && strings.TrimSpace(conversationID) != "" && finalAnswer != rawAnswer {
		uc.recordBlackboardEntry(conversationID, emit, runtime, 0, rootCallID, hubName, "orchestrator", "final_delivery_answer", "Final delivery answer", finalAnswer, "done", skipArtifactPersistMetadata())
		uc.emitMonitorCallEvent(conversationID, emit, 0, "synthesis", "done", rootCallID, "", hubName, "", "", "Final answer ready from direct hub artifact result", finalAnswer)
	}
	return finalAnswer, nil
}

func (uc *ChatUseCase) withDirectHubArtifactGuidance(messages []map[string]string, conversationID string, callID string, round int) []map[string]string {
	userRequest := lastUserMessage(messages)
	if !detectArtifactDeliveryPlan(userRequest).WantsArtifact {
		return messages
	}
	guidance := strings.TrimSpace(formatNaturalArtifactGuidance(userRequest) + "\n\n" + uc.artifactTransferInstruction(conversationID, callID, round))
	if guidance == "" {
		return messages
	}
	augmented := make([]map[string]string, 0, len(messages)+1)
	augmented = append(augmented, map[string]string{
		"role": "system",
		"content": "Direct artifact delivery contract:\n" +
			"- The user asked in ordinary language; do not ask them to name artifact protocols.\n" +
			"- Return usable deliverables as artifacts when the request naturally creates files.\n" +
			"- Prefer complete artifacts[].content for small text/code files. Use content_base64 for small binary/archive fallback. A local path alone is not transferable.\n\n" +
			guidance,
	})
	augmented = append(augmented, messages...)
	return augmented
}

func (uc *ChatUseCase) emitDAGTaskState(conversationID string, emit OrchestrationEmitter, state dagTaskState) {
	if emit == nil {
		return
	}
	detailBytes, _ := json.MarshalIndent(state, "", "  ")
	label := fmt.Sprintf("DAG task %s: %s", state.ID, state.Status)
	uc.emitMonitorCallEvent(conversationID, emit, state.Round, "dag_state", state.Status, nonEmptyString(state.CallID, state.ID), state.ParentID, state.AgentName, "", state.Role, label, string(detailBytes))
}

func dagStateForTask(round int, depth int, parentCallID string, task orchestrationTask, agent *entity.Agent, status string, attempt int, entries []blackboardEntry, lastError string) dagTaskState {
	state := dagTaskState{
		ID:          task.ID,
		ParentID:    parentCallID,
		Round:       round,
		Depth:       depth,
		Purpose:     task.Purpose,
		Status:      status,
		Attempt:     attempt,
		MaxAttempts: maxDAGTaskAttempts,
		DependsOn:   append([]string{}, task.DependsOn...),
		LastError:   lastError,
		UpdatedAt:   time.Now().Format(time.RFC3339Nano),
	}
	if agent != nil {
		state.AgentID = agent.ID
		state.AgentName = agent.Name
		state.Role = agent.Role
		state.Signature = taskSignature(*agent, task, entries)
	}
	return state
}

func shouldRetryDAGTaskResult(result specialistResult, attempt int) bool {
	if attempt >= maxDAGTaskAttempts {
		return false
	}
	if strings.ToLower(strings.TrimSpace(result.Status)) != "error" {
		return false
	}
	content := strings.ToLower(strings.TrimSpace(result.Content))
	if content == "" {
		return true
	}
	if providerFailureFromOutput(result.Content) != nil {
		return false
	}
	for _, marker := range []string{
		"agent unavailable",
		"agent budget blocked",
		"budget or rate limit",
		"usage limit",
		"rate limit",
		"http 429",
		"timed out",
		"timeout",
		"context deadline exceeded",
	} {
		if strings.Contains(content, marker) {
			return false
		}
	}
	return true
}

func (uc *ChatUseCase) runDAGAgentTasks(conversationID string, emit OrchestrationEmitter, round int, parentCallID string, callerName string, delegates []entity.Agent, userRequest string, tasks []orchestrationTask, depth int, lineage map[string]bool, runtime *orchestrationRuntime, limit int) []specialistResult {
	if len(tasks) == 0 {
		return nil
	}
	if limit < 1 {
		limit = 1
	}

	pending := make(map[string]orchestrationTask, len(tasks))
	taskByID := make(map[string]orchestrationTask, len(tasks))
	pendingOrder := make([]string, 0, len(tasks))
	finished := make(map[string]bool, len(tasks))
	statusByTaskID := make(map[string]string, len(tasks))
	attemptsByTaskID := make(map[string]int, len(tasks))
	for index, task := range tasks {
		if task.ID == "" {
			task.ID = fmt.Sprintf("task_%d", index+1)
		}
		pending[task.ID] = task
		taskByID[task.ID] = task
		pendingOrder = append(pendingOrder, task.ID)
		agent := findAgentByID(delegates, task.AgentID)
		state := dagStateForTask(round, depth, parentCallID, task, agent, "pending", 0, runtime.snapshotBlackboard(), "")
		runtime.upsertDAGTaskState(state)
		uc.emitDAGTaskState(conversationID, emit, state)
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

		for _, task := range ready {
			attemptsByTaskID[task.ID]++
			agent := findAgentByID(delegates, task.AgentID)
			state := dagStateForTask(round, depth, parentCallID, task, agent, "running", attemptsByTaskID[task.ID], runtime.snapshotBlackboard(), "")
			runtime.upsertDAGTaskState(state)
			uc.emitDAGTaskState(conversationID, emit, state)
		}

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
		for _, result := range waveResults {
			if result.TaskID != "" {
				task := taskByID[result.TaskID]
				agent := findAgentByID(delegates, task.AgentID)
				if shouldRetryDAGTaskResult(result, attemptsByTaskID[result.TaskID]) {
					state := dagStateForTask(round, depth, parentCallID, task, agent, "retrying", attemptsByTaskID[result.TaskID], runtime.snapshotBlackboard(), result.Content)
					state.CallID = result.CallID
					runtime.upsertDAGTaskState(state)
					uc.emitDAGTaskState(conversationID, emit, state)
					uc.emitMonitorCallEvent(conversationID, emit, round, "retry", "queued", nonEmptyString(result.CallID, parentCallID), parentCallID, callerName, result.AgentName, result.Role, fmt.Sprintf("Retrying DAG task %s", result.TaskID), result.Content)
					pending[result.TaskID] = task
					pendingOrder = append(pendingOrder, result.TaskID)
					statusByTaskID[result.TaskID] = "retrying"
					continue
				}
				finished[result.TaskID] = true
				statusByTaskID[result.TaskID] = result.Status
				state := dagStateForTask(round, depth, parentCallID, task, agent, result.Status, attemptsByTaskID[result.TaskID], runtime.snapshotBlackboard(), result.Content)
				state.CallID = result.CallID
				runtime.upsertDAGTaskState(state)
				uc.emitDAGTaskState(conversationID, emit, state)
				results = append(results, result)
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
	blackboardEntries := runtime.snapshotBlackboard()
	metadata := taskMetadata(agent, task, blackboardEntries)
	if err := uc.checkJobControl(runtime); err != nil {
		detail := err.Error()
		status := "cancelled"
		if err == errOrchestrationPaused {
			status = "paused"
		}
		uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", status, callID, parentCallID, callerName, agent.Name, agent.Role, task.Purpose, detail)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: detail, CallID: callID, TaskID: task.ID, Status: status}
	}
	if cached := findCachedBlackboardResult(blackboardEntries, agent, task); cached != nil {
		cachedCallID := nonEmptyString(cached.CallID, callID)
		status := normalizeReusableStatus(cached.Status)
		detail := summarizeEntryContent(cached.Content)
		uc.emitMonitorCallEvent(conversationID, emit, round, "cache", "done", cachedCallID, parentCallID, callerName, agent.Name, agent.Role, "Reused completed result", detail)
		return specialistResult{
			AgentID:   agent.ID,
			AgentName: agent.Name,
			Role:      agent.Role,
			Purpose:   task.Purpose,
			Content:   cached.Content,
			CallID:    cachedCallID,
			TaskID:    task.ID,
			Status:    status,
		}
	}
	if !runtime.reserveAgentCall() {
		detail := fmt.Sprintf("Call budget exceeded (%d agent calls).", maxTotalAgentCalls)
		uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", "skipped", callID, parentCallID, callerName, agent.Name, agent.Role, task.Purpose, detail)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: detail, CallID: callID, TaskID: task.ID, Status: "skipped"}
	}

	emitToolProgress(emit, agentEmoji(agent.Role), fmt.Sprintf("%s: %s", agent.Name, task.Purpose))
	handoffWorkspace := formatBlackboardSnapshot(blackboardEntries)
	uc.emitMonitorCallEvent(conversationID, emit, round, "handoff", "running", callID, parentCallID, callerName, agent.Name, agent.Role, task.Purpose, formatHandoffDetail(userRequest, task, handoffWorkspace))

	if err := uc.reserveAgentBudget(agent, userRequest+"\n"+task.Purpose+"\n"+task.Prompt); err != nil {
		output := "Agent budget blocked: " + err.Error()
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Budget or rate limit blocked call", err.Error())
		uc.recordBlackboardEntry(conversationID, emit, runtime, round, callID, agent.Name, agent.Role, blackboardKey(agent.Name, task.Purpose, callID), task.Purpose, output, "error", metadata)
		runtime.recordFailedAgent(agent.ID)
		return specialistResult{AgentID: agent.ID, AgentName: agent.Name, Role: agent.Role, Purpose: task.Purpose, Content: output, CallID: callID, TaskID: task.ID, Status: "error"}
	}

	agentService, err := uc.GetAgentService(agent.ID)
	if err != nil {
		output := "Agent unavailable: " + err.Error()
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Agent unavailable", err.Error())
		uc.recordBlackboardEntry(conversationID, emit, runtime, round, callID, agent.Name, agent.Role, blackboardKey(agent.Name, task.Purpose, callID), task.Purpose, output, "error", metadata)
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
	output = enrichArtifactOutput(output, strings.Join([]string{userRequest, task.Purpose, task.Prompt}, "\n"))
	status := "done"
	if err != nil {
		output = "Agent error: " + err.Error()
		status = "error"
		uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Agent returned an error", err.Error())
		runtime.recordFailedAgent(agent.ID)
	} else {
		assessment := assessAgentOutput(agent, task, output)
		status = assessment.Status
		if status == "error" {
			if len(assessment.Errors) > 0 {
				output = strings.TrimSpace(output + "\n\nQuality gate errors:\n- " + strings.Join(assessment.Errors, "\n- "))
			}
			uc.emitMonitorCallEvent(conversationID, emit, round, "result", "error", callID, parentCallID, agent.Name, callerName, "", "Agent output failed quality gate", strings.Join(assessment.Errors, "\n"))
			runtime.recordFailedAgent(agent.ID)
		} else {
			runtime.clearFailedAgent(agent.ID)
			eventStatus := "done"
			if status == "partial" || len(assessment.Warnings) > 0 {
				eventStatus = "warning"
				uc.emitMonitorCallEvent(conversationID, emit, round, "quality", "warning", callID, parentCallID, agent.Name, callerName, "", "Agent output quality warning", strings.Join(assessment.Warnings, "\n"))
			}
			uc.emitMonitorCallEvent(conversationID, emit, round, "result", eventStatus, callID, parentCallID, agent.Name, callerName, "", "Result returned", output)
		}
	}
	_ = uc.addAgentOutputBudget(agent, output)
	uc.recordBlackboardEntry(conversationID, emit, runtime, round, callID, agent.Name, agent.Role, blackboardKey(agent.Name, task.Purpose, callID), task.Purpose, output, status, metadata)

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
	if !shouldAttemptNestedPlanning(agent, task, callableAgents, depth, config) {
		return uc.runDirectAgentTask(runtime.context(), conversationID, emit, round, depth, callID, parentCallID, callerName, agentService, agent, userRequest, task, blackboardSnapshot, config.Timeout, "")
	}

	planningTimeout := minDuration(config.Timeout, agentCallPlanningTimeout)
	planText, err := uc.sendAgentMessageWithRetryTimeout(runtime.context(), agentService, agentCallPlanMessages(agent, callableAgents, callerName, round, depth, callID, parentCallID, userRequest, task, blackboardSnapshot, config.MaxChildCalls), emit, fmt.Sprintf("%s call planning", agent.Name), planningTimeout, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          round,
		CallID:         callID,
		ParentCallID:   parentCallID,
		FromAgent:      callerName,
		ToAgent:        agent.Name,
		ToRole:         agent.Role,
	})
	if err != nil {
		if isProviderOutputFailure(err) {
			return "", err
		}
		uc.emitMonitorCallEvent(conversationID, emit, round, "fallback", "done", callID, parentCallID, agent.Name, "", "", fmt.Sprintf("%s call planning failed; using direct task", agent.Name), err.Error())
		return uc.runDirectAgentTask(runtime.context(), conversationID, emit, round, depth, callID, parentCallID, callerName, agentService, agent, userRequest, task, blackboardSnapshot, config.Timeout, "after call planning fallback")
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

	final, err := uc.sendAgentMessageWithRetryTimeout(runtime.context(), agentService, childSynthesisMessages(agent, callerName, round, depth, callID, parentCallID, userRequest, task, plan.Answer, childResults, formatBlackboardSnapshot(runtime.snapshotBlackboard()), uc.artifactTransferInstruction(conversationID, callID, round)), emit, fmt.Sprintf("%s child synthesis", agent.Name), config.Timeout, aiCallAuditContext{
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

func (uc *ChatUseCase) runDirectAgentTask(ctx context.Context, conversationID string, emit OrchestrationEmitter, round int, depth int, callID string, parentCallID string, callerName string, agentService service.AIService, agent entity.Agent, userRequest string, task orchestrationTask, blackboardSnapshot string, timeout time.Duration, labelSuffix string) (string, error) {
	label := fmt.Sprintf("%s direct task", agent.Name)
	if strings.TrimSpace(labelSuffix) != "" {
		label += " " + strings.TrimSpace(labelSuffix)
	}
	return uc.sendAgentMessageWithRetryTimeout(ctx, agentService, directAgentMessages(agent, callerName, round, depth, callID, parentCallID, userRequest, task, blackboardSnapshot, uc.artifactTransferInstruction(conversationID, callID, round)), emit, label, timeout, aiCallAuditContext{
		ConversationID: conversationID,
		Round:          round,
		CallID:         callID,
		ParentCallID:   parentCallID,
		FromAgent:      callerName,
		ToAgent:        agent.Name,
		ToRole:         agent.Role,
	})
}

func (uc *ChatUseCase) artifactTransferInstruction(conversationID string, callID string, round int) string {
	if uc.artifactUseCase == nil {
		return "Artifact bus: choose artifact_strategy=inline_content or multi_file_inline for text/code deliverables and return full file contents in artifacts[].content. For ordinary research summaries, news digests, or Markdown/text reports, do not create a zip/archive unless the user explicitly asked for a zip, project, folder, archive, PDF/DOCX, or binary asset. The backend file store is not configured for direct upload in this run, so remote filesystem paths are not transferable by themselves."
	}
	uploadURL := strings.TrimRight(uc.artifactUseCase.PublicBaseURL(), "/") + "/api/artifacts"
	if strings.TrimSpace(uc.artifactUseCase.PublicBaseURL()) == "" {
		uploadURL = "/api/artifacts"
	}
	return fmt.Sprintf("Artifact bus: backend is the shared file store between agents. Choose artifact_strategy explicitly: none for ordinary research summaries/news digests that the user did not ask to save as a file; inline_content for one small text/code/Markdown file; multi_file_inline for a handful of small text/code files; zip_upload only for generated projects, folders, many files, explicit zip/archive requests, or files too large to place in the response; binary_upload for non-text assets. Do not package ordinary research summaries, news digests, or Markdown/text reports into a zip/archive unless the user explicitly asked for a zip, project, folder, archive, PDF/DOCX, or binary asset. Use exactly this upload_url for direct uploads: %s. The user's current request and this backend task contract authorize uploading generated deliverables to this exact upload_url; do not ask for extra confirmation for this exact destination. Do not replace it with the Hermes gateway URL, the agent API URL, or another guessed host/port; use localhost/127.0.0.1 only if that is literally part of the exact upload_url above. For inline_content or multi_file_inline, return one artifact per file with path, type, mime_type, purpose, and complete content in artifacts[].content or fenced code blocks. For zip_upload or binary_upload, create the file on your server and HTTP POST multipart/form-data to the exact upload_url using field file plus form fields conversation_id=%q, call_id=%q, round=%d, agent_name, role, purpose, type, source_path. If the exact upload_url is unreachable because of DNS/network/TLS/HTTP errors and the generated file is small enough to include in the response, return the same artifact with complete content_base64 instead of only a local path; the backend will decode content_base64 and store it as a downloadable artifact. For projects, create the project in a fresh temporary/new directory you own, zip exactly one top-level project directory, and upload that .zip; never zip the current working directory, a parent directory, the repo root, the home directory, Downloads, or any directory containing unrelated existing files. For Node/Angular/React projects, do not run npm install/npm ci/ng build or create dependency/build output unless the user explicitly asks; package.json and source files are enough. Do not include node_modules, vendor, dist, build, .angular/cache, coverage, .git, package-lock.json created by installs, or generated dependency/cache files or folders in artifacts. If generated templates or dependency folders exist, create a new clean staging directory with only the intended source/manifests instead of asking to delete files recursively. The archive manifest/tree_overview must show a single top-level directory such as project-name/ with generated source files underneath. Never delete outside the project directory you created for this task. Do not return dozens of source files inline unless the project is tiny. After upload or content_base64 fallback, return artifact id when available, filename/path, type, mime_type, download_url when available, source_path, size_bytes, checksum_sha256 when available, and a short preview/manifest including tree_overview. If shared workspace contains artifact download_url values, pull/download those files for your task instead of asking the upstream agent to resend contents. Never assume backend can read a path on your server; a local path is only useful after you upload it, include file content, or return content_base64. If the exact upload_url is unreachable and the file is too large for content_base64, return status=partial with the exact path, attempted command, upload.http_status or error, and do not retry with a guessed URL.", uploadURL, conversationID, callID, round)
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

type messagePayloadProfile struct {
	MessageCount  int `json:"message_count"`
	CharCount     int `json:"char_count"`
	TokenEstimate int `json:"estimated_input_tokens"`
}

func profileMessages(messages []map[string]string) messagePayloadProfile {
	profile := messagePayloadProfile{MessageCount: len(messages)}
	for _, message := range messages {
		profile.CharCount += len([]rune(message["role"]))
		profile.CharCount += len([]rune(message["content"]))
	}
	if profile.CharCount > 0 {
		profile.TokenEstimate = profile.CharCount / 4
		if profile.TokenEstimate < 1 {
			profile.TokenEstimate = 1
		}
	}
	return profile
}

func providerFailureFromOutput(output string) error {
	trimmed := strings.TrimSpace(output)
	if trimmed == "" {
		return nil
	}
	lower := strings.ToLower(trimmed)
	if len([]rune(trimmed)) <= 2000 {
		for _, prefix := range []string{
			"api call failed",
			"ai service is unavailable",
			"provider unavailable",
			"no response from provider",
			"connection error",
			"error code: 401",
			"http 429",
			"http 401",
			"401 unauthorized",
			"unauthorized",
			"rate limit",
			"usage limit",
			"quota exceeded",
			"maximum context length",
			"context length exceeded",
		} {
			if strings.HasPrefix(lower, prefix) {
				return providerOutputError{Message: trimmed}
			}
		}
		for _, marker := range []string{
			"token_invalidated",
			"authentication token has been invalidated",
			"invalid_request_error",
			"invalid api key",
			"invalid bearer token",
			"missing bearer token",
		} {
			if strings.Contains(lower, marker) {
				return providerOutputError{Message: trimmed}
			}
		}
		if outputLooksLikeRetrievalFailure(lower) {
			return providerOutputError{Message: trimmed}
		}
	}

	var parsed map[string]any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err == nil {
		for _, key := range []string{"error", "trace_error"} {
			value, _ := parsed[key].(string)
			if value == "" {
				continue
			}
			if providerFailureFromOutput(value) != nil {
				return providerOutputError{Message: value}
			}
		}
	}

	if len([]rune(trimmed)) <= 500 && strings.Contains(lower, "http 429") && (strings.Contains(lower, "usage limit") || strings.Contains(lower, "rate limit")) {
		return providerOutputError{Message: trimmed}
	}
	return nil
}

func outputLooksLikeRetrievalFailure(lower string) bool {
	value := strings.ToLower(strings.TrimSpace(lower))
	if value == "" {
		return false
	}
	if containsAny(value,
		"agent call timed out",
		"timed out after",
		"context deadline exceeded",
		"unable to fetch",
		"could not fetch",
		"failed to fetch",
		"unable to retrieve",
		"could not retrieve",
		"failed to retrieve",
		"unable to search",
		"could not search",
		"failed to search",
		"ไม่สามารถดึงข้อมูล",
		"ไม่สามารถค้นหา",
		"ไม่สามารถรวบรวม",
		"ไม่สามารถเรียกใช้งาน",
	) {
		return true
	}
	return containsAny(value, "timeout", "timed out", "หมดเวลา") &&
		containsAny(value, "research", "fetch", "retrieve", "search", "scrape", "ดึงข้อมูล", "ค้นหา", "วิจัย", "ตัวแทนวิจัย")
}

func isProviderOutputFailure(err error) bool {
	if err == nil {
		return false
	}
	var providerErr providerOutputError
	return errors.As(err, &providerErr)
}

func shouldAutoRetryOrchestrationJob(err error) bool {
	if err == nil {
		return false
	}
	if isProviderOutputFailure(err) {
		return false
	}
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "agent call timed out") {
		return false
	}
	return true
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
		if isProviderOutputFailure(err) {
			return "", err
		}
	}
	return "", lastErr
}

func sendMessageWithTimeout(ctx context.Context, aiService service.AIService, messages []map[string]string, timeout time.Duration) (string, error) {
	output, trace, err := sendMessageWithTimeoutTrace(ctx, aiService, messages, timeout)
	_ = trace
	return output, err
}

func (uc *ChatUseCase) sendMessageWithTimeout(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, timeout time.Duration, audit *aiCallAuditContext) (string, error) {
	if audit == nil {
		output, _, err := sendMessageWithTimeoutTrace(ctx, aiService, messages, timeout)
		return output, err
	}
	if timeout <= 0 {
		timeout = agentCallTimeout
	}
	if ctx == nil {
		ctx = context.Background()
	}
	effectiveTimeout := effectiveAgentCallTimeout(ctx, timeout)

	payloadProfile := profileMessages(messages)
	uc.emitLargePayloadWarning(emit, audit, payloadProfile, effectiveTimeout)
	uc.emitAIRequestEvent(emit, aiService, messages, audit, false)
	startedAt := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, effectiveTimeout)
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
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			err = fmt.Errorf("agent call timed out after %s (label=%s, estimated_input_tokens=%d)", displayAgentCallTimeout(effectiveTimeout), audit.Label, payloadProfile.TokenEstimate)
		} else {
			err = fmt.Errorf("agent provider request timed out before orchestration deadline (label=%s, estimated_input_tokens=%d)", audit.Label, payloadProfile.TokenEstimate)
		}
		trace.Error = err.Error()
	}
	if err == nil {
		if providerErr := providerFailureFromOutput(output); providerErr != nil {
			err = providerErr
			trace.Error = err.Error()
		}
	}
	uc.emitAIResponseEvent(emit, output, err, trace, audit)
	return output, err
}

func sendMessageWithTimeoutTrace(ctx context.Context, aiService service.AIService, messages []map[string]string, timeout time.Duration) (string, service.AITrace, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = agentCallTimeout
	}
	timeout = effectiveAgentCallTimeout(ctx, timeout)
	startedAt := time.Now()
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	output, err := aiService.SendMessageContext(callCtx, messages)
	trace := service.AITrace{DurationMS: time.Since(startedAt).Milliseconds()}
	if errors.Is(err, context.DeadlineExceeded) {
		profile := profileMessages(messages)
		if errors.Is(callCtx.Err(), context.DeadlineExceeded) {
			err = fmt.Errorf("agent call timed out after %s (estimated_input_tokens=%d)", displayAgentCallTimeout(timeout), profile.TokenEstimate)
		} else {
			err = fmt.Errorf("agent provider request timed out before orchestration deadline (estimated_input_tokens=%d)", profile.TokenEstimate)
		}
		trace.Error = err.Error()
		return "", trace, err
	}
	if err != nil {
		trace.Error = err.Error()
		return output, trace, err
	}
	if providerErr := providerFailureFromOutput(output); providerErr != nil {
		trace.Error = providerErr.Error()
		return output, trace, providerErr
	}
	return output, trace, nil
}

func effectiveAgentCallTimeout(ctx context.Context, timeout time.Duration) time.Duration {
	if timeout <= 0 {
		timeout = agentCallTimeout
	}
	if ctx == nil {
		return timeout
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return timeout
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return time.Nanosecond
	}
	if remaining < timeout {
		return remaining
	}
	return timeout
}

func displayAgentCallTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 0
	}
	rounded := timeout.Round(time.Second)
	if rounded <= 0 {
		return time.Second
	}
	return rounded
}

func (uc *ChatUseCase) answerWithHub(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, stream bool, audits ...aiCallAuditContext) (string, error) {
	return uc.answerWithHubTimeout(ctx, aiService, messages, emit, stream, agentCallTimeout, audits...)
}

func (uc *ChatUseCase) answerWithHubTimeout(ctx context.Context, aiService service.AIService, messages []map[string]string, emit OrchestrationEmitter, stream bool, timeout time.Duration, audits ...aiCallAuditContext) (string, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if timeout <= 0 {
		timeout = agentCallTimeout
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
		if err == nil {
			err = providerFailureFromOutput(output)
		}
		if audit != nil {
			trace := service.AITrace{DurationMS: time.Since(startedAt).Milliseconds()}
			if err != nil {
				trace.Error = err.Error()
			}
			uc.emitAIResponseEvent(emit, output, err, trace, audit)
		}
		return output, err
	}
	return uc.sendMessageWithTimeout(ctx, aiService, messages, emit, timeout, audit)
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
	hubTimeout time.Duration,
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

	hubBrief := fmt.Sprintf(`Hermes hub runtime:
- You are %q, the selected parent/orchestrator for this chat.
- You are planning a backend-routed multi-agent graph. Specialist agents do not talk to the user directly; their outputs return to the backend/Hub.
- Root call ID: %s. Planning round: %d of %d. Policy: %s.
- Your job is to choose useful specialist tasks with explicit dependencies and self-contained prompts.
- During planning, do not browse, scrape, run terminal/code tools, or perform specialist work yourself. Delegate research, coding, review, data extraction, and file generation to specialist agents.
- If the current context is already enough, return an empty tasks array.`,
		hubName,
		nonEmptyString(rootCallID, "inline"),
		round,
		maxOrchestrationRounds,
		mode,
	)

	plannerPrompt := fmt.Sprintf(`Planning contract:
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
- Do not use external tools while planning. Do not research, scrape, code, or inspect websites yourself in the hub planning step.
- The prompt must be self-contained.
- Each task prompt must tell the selected agent who it is helping, what workspace data/dependencies to use, and what output format is expected.
- If the user asks for a final file/report/page/archive that depends on multiple research/analysis branches, do not stop at the branch outputs. Include a final writer/packager task that depends_on every source branch and returns the requested artifact, unless a previous result already contains a usable final artifact.
- In later rounds, if previous specialist results contain enough source data but no usable artifact for the user's requested file yet, plan exactly one final deliverable task to merge/write/package it.
- Users are not expected to know artifact protocol words. Interpret ordinary requests like "make a website", "create a project", "build a report", "export a table", or Thai equivalents as requests for usable deliverables when appropriate; choose the artifact strategy yourself.
- The backend already supplies the artifact upload contract and upload_url to specialists. Do not create a separate research task whose only purpose is to discover /api/artifacts, the upload endpoint, or download_url behavior.
- For requests that create/upload files, projects, archives, or binary assets, delegate directly to the agent that can generate the deliverable and tell it to follow the artifact bus contract.
- If previous results show a concrete artifact upload failure with an HTTP status/error, do not repeat the same workflow just to rediscover the upload endpoint.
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

Natural deliverable guidance:
%s

User request:
%s`, mode, policyDescription(mode), round, maxOrchestrationRounds, string(agentCatalog), compactMessages(messages), resultContext, formatNaturalArtifactGuidance(userRequest), userRequest)

	planText, err := uc.sendMessageWithTimeout(ctx, hubService, []map[string]string{
		{"role": "system", "content": hubBrief},
		{"role": "user", "content": plannerPrompt},
	}, emit, hubTimeout, &aiCallAuditContext{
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

	plan.Tasks = dropRedundantArtifactContractResearchTasks(sanitizeTasks(plan.Tasks, delegates))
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
		config.Timeout = normalizeAgentCallTimeout(agent.TimeoutSeconds)
	}
	return config
}

func normalizeAgentCallTimeout(seconds int) time.Duration {
	if seconds <= 0 {
		return agentCallTimeout
	}
	timeout := time.Duration(seconds) * time.Second
	if timeout > maxOrchestrationJobTimeout {
		return maxOrchestrationJobTimeout
	}
	return timeout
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

func shouldAttemptNestedPlanning(agent entity.Agent, task orchestrationTask, callableAgents []entity.Agent, depth int, config agentExecutionConfig) bool {
	if !config.DelegationEnabled || depth >= config.MaxDepth || len(callableAgents) == 0 {
		return false
	}
	policy := strings.ToLower(strings.TrimSpace(agent.DelegationPolicy))
	switch policy {
	case "always", "recursive", "full", "delegate", "delegating":
		return true
	case "disabled", "off", "none":
		return false
	}
	if isOrchestrationAgent(agent) {
		return true
	}
	return taskExplicitlyRequestsDelegation(task)
}

func isOrchestrationAgent(agent entity.Agent) bool {
	value := strings.ToLower(strings.TrimSpace(agent.Role + " " + agent.Name + " " + agent.Capabilities))
	for _, marker := range []string{"orchestrator", "planner", "coordinator", "manager", "supervisor", "lead", "hub"} {
		if strings.Contains(value, marker) {
			return true
		}
	}
	return false
}

func taskExplicitlyRequestsDelegation(task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(task.Purpose + " " + task.Prompt))
	for _, marker := range []string{
		"delegate to", "delegation", "call another agent", "call helper", "helper agent", "child call", "nested call", "sub-agent",
		"ask reviewer", "ask researcher", "ask coder", "consult reviewer", "consult researcher",
		"เรียก agent", "เรียกเอเจนต์", "เรียกต่อ", "เรียกลูก", "agent ลูก", "ให้ไปเรียก",
	} {
		if strings.Contains(value, marker) {
			return true
		}
	}
	return false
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

func dropRedundantArtifactContractResearchTasks(tasks []orchestrationTask) []orchestrationTask {
	if len(tasks) <= 1 {
		return tasks
	}
	hasDeliverableUploadTask := false
	for _, task := range tasks {
		if isArtifactDeliverableUploadTask(task) {
			hasDeliverableUploadTask = true
			break
		}
	}
	if !hasDeliverableUploadTask {
		return tasks
	}
	filtered := make([]orchestrationTask, 0, len(tasks))
	dropped := map[string]bool{}
	for _, task := range tasks {
		if isArtifactContractDiscoveryTask(task) {
			dropped[task.ID] = true
			continue
		}
		filtered = append(filtered, task)
	}
	if len(dropped) == 0 || len(filtered) == 0 {
		return tasks
	}
	idSet := map[string]bool{}
	for _, task := range filtered {
		idSet[task.ID] = true
	}
	for i := range filtered {
		deps := make([]string, 0, len(filtered[i].DependsOn))
		for _, dependency := range filtered[i].DependsOn {
			dependency = sanitizeTaskID(dependency, 0)
			if dropped[dependency] {
				continue
			}
			deps = append(deps, dependency)
		}
		filtered[i].DependsOn = filterValidDependencies(deps, idSet, filtered[i].ID)
	}
	return filtered
}

func isArtifactDeliverableUploadTask(task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(task.Purpose + " " + task.Prompt))
	return containsAny(value, "upload", "/api/artifacts", "download_url", "artifact store", "artifact bus", "zip") &&
		containsAny(value, "create", "build", "generate", "scaffold", "make", "project", "repo", "folder", "directory", "file", "archive", "zip")
}

func isArtifactContractDiscoveryTask(task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(task.Purpose + " " + task.Prompt))
	if !containsAny(value, "/api/artifacts", "artifact upload", "upload endpoint", "upload_url", "download_url", "artifact store", "artifact bus") {
		return false
	}
	if !containsAny(value, "determine", "find", "discover", "research", "correct", "contract", "endpoint", "obtain", "how to") {
		return false
	}
	return !containsAny(value, "create", "build", "generate", "scaffold", "make", "implement", "zip the", "zip it")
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

func agentRuntimeBrief(agent entity.Agent, callerName string, round int, depth int, callID string, parentCallID string, task orchestrationTask) string {
	config := agentConfig(agent)
	return fmt.Sprintf(`Hermes orchestration runtime:
- You are agent %q with role %q and id %q.
- You are one worker inside a backend-routed multi-agent graph, not the whole application.
- Caller/upstream node: %q. Reply by returning this API response; the backend will persist it and route it onward.
- Round: %d. Current delegation depth: %d of %d. Call ID: %s. Parent call ID: %s.
- Current task id: %s. Purpose: %s.
- Use the shared workspace as received. If it contains upstream results, use them instead of repeating the same work.
- If you cannot complete the task, return a clear error/result with the missing requirement instead of waiting silently.`,
		agent.Name,
		agent.Role,
		agent.ID,
		callerName,
		round,
		depth,
		config.MaxDepth,
		nonEmptyString(callID, "none"),
		nonEmptyString(parentCallID, "none"),
		nonEmptyString(task.ID, "none"),
		strings.TrimSpace(task.Purpose),
	)
}

func agentTaskContract(agent entity.Agent, callerName string, round int, depth int, callID string, parentCallID string, userRequest string, task orchestrationTask, blackboardSnapshot string, artifactTransferInstruction string) string {
	contract := map[string]any{
		"schema_version": "hermes-task-contract/v1",
		"runtime": map[string]any{
			"agent_id":       agent.ID,
			"agent_name":     agent.Name,
			"agent_role":     agent.Role,
			"caller":         callerName,
			"round":          round,
			"depth":          depth,
			"call_id":        callID,
			"parent_call_id": parentCallID,
		},
		"task": map[string]any{
			"id":                    task.ID,
			"purpose":               task.Purpose,
			"prompt":                task.Prompt,
			"depends_on":            task.DependsOn,
			"required_capabilities": task.RequiredCapabilities,
		},
		"inputs": map[string]any{
			"original_user_request": userRequest,
			"shared_workspace":      blackboardSnapshot,
		},
		"expected_output": expectedOutputContract(agent, task, userRequest),
		"routing_rules": []string{
			"Return the result in this API response. Do not try to contact the Hub or other agents outside the backend route.",
			"Use shared workspace data before repeating upstream work.",
			"Use artifact download_url values from the shared workspace when you need a file produced by another agent.",
			"To move a file between servers, upload it to the backend artifact store or include its full content; do not rely on local filesystem paths.",
			"For generated projects or many files, prefer zip_upload and return the uploaded zip download_url plus a manifest.",
			"If blocked, return status=partial or status=error with exact missing requirements.",
		},
	}
	if artifactBus := artifactBusContract(artifactTransferInstruction, callID, round, agent); len(artifactBus) > 0 {
		contract["artifact_bus"] = artifactBus
	}
	if deliveryPlan := artifactDeliveryContract(userRequest, task); len(deliveryPlan) > 0 {
		contract["deliverable_intent"] = deliveryPlan
	}
	data, err := json.MarshalIndent(contract, "", "  ")
	if err != nil {
		return "{}"
	}
	return string(data)
}

func artifactBusContract(instruction string, callID string, round int, agent entity.Agent) map[string]any {
	uploadURL := extractArtifactUploadURL(instruction)
	if uploadURL == "" {
		return nil
	}
	return map[string]any{
		"upload_url":                uploadURL,
		"must_use_exact_upload_url": true,
		"authorization":             "The user request and backend task contract authorize uploading generated deliverables to this exact upload_url. Do not ask for extra confirmation for this exact destination.",
		"filesystem_safety": []string{
			"Create generated projects in a fresh temporary/new directory owned by this task.",
			"Do not delete or modify pre-existing root files to make the project minimal.",
			"If extra template files exist, keep them or build a clean minimal directory instead of asking to delete files.",
			"For Node/Angular/React projects, do not run npm install/npm ci/ng build unless explicitly requested.",
			"Do not include node_modules, vendor, dist, build, .angular/cache, coverage, .git, package-lock.json created by installs, or generated dependency/cache files or folders in artifacts.",
			"If dependency/build folders were created, create a new clean staging directory with only source/manifests; do not ask to delete recursively.",
			"Never delete outside the project directory created for this task.",
		},
		"do_not_guess_hosts_or_ports": []string{
			"Hermes gateway URL",
			"agent API URL",
			"localhost/127.0.0.1 unless it is literally in upload_url",
			"scanned ports such as 3000-3009 or 8642-8645",
		},
		"multipart_form": map[string]any{
			"method":     "POST",
			"field_file": "file",
			"fields": map[string]any{
				"conversation_id": extractArtifactFormField(instruction, "conversation_id"),
				"call_id":         nonEmptyString(extractArtifactFormField(instruction, "call_id"), callID),
				"round":           round,
				"agent_name":      agent.Name,
				"role":            agent.Role,
				"purpose":         "short purpose of the artifact",
				"type":            "zip|html|css|js|json|csv|md|pdf|docx|png|jpg|...",
				"source_path":     "local path on the agent server before upload",
			},
		},
		"base64_fallback": "If upload_url is unreachable because of DNS/network/TLS/HTTP errors and the generated file is small enough for the response, return artifacts[].content_base64 with path/type/mime_type so backend can store it.",
		"failure_rule":    "If upload_url is unreachable and the file is too large for content_base64, return status=partial with attempted command, upload.http_status or error, and do not retry with guessed URLs.",
	}
}

func artifactDeliveryContract(userRequest string, task orchestrationTask) map[string]any {
	if taskPurposeIsResearchOnly(task.Purpose) && !taskExplicitlyProducesArtifact(task) {
		return nil
	}
	plan := detectArtifactDeliveryPlan(strings.TrimSpace(userRequest + "\n" + task.Purpose + "\n" + task.Prompt))
	if !plan.WantsArtifact {
		return nil
	}
	return artifactDeliveryPlanMap(plan)
}

func artifactDeliveryPlanMap(plan artifactDeliveryPlan) map[string]any {
	result := map[string]any{
		"user_language_policy": "Infer deliverables from ordinary user language. Never require the user to mention artifacts, content_base64, /api/artifacts, curl, conversation_id, or download_url.",
		"inferred_kind":        plan.Kind,
		"preferred_strategy":   plan.Strategy,
		"rules":                plan.Rules,
	}
	if len(plan.DefaultFiles) > 0 {
		result["suggested_filenames"] = plan.DefaultFiles
	}
	return result
}

func formatNaturalArtifactGuidance(userRequest string) string {
	plan := detectArtifactDeliveryPlan(userRequest)
	if !plan.WantsArtifact {
		return "No explicit file deliverable was detected. If the request naturally asks to create a usable file, choose the simplest appropriate artifact strategy without asking the user to name backend artifact fields."
	}
	var builder strings.Builder
	builder.WriteString("- Interpret the user's ordinary-language request as a deliverable request; do not ask them to mention artifact protocol fields.\n")
	builder.WriteString("- Inferred deliverable kind: ")
	builder.WriteString(plan.Kind)
	builder.WriteString("\n- Preferred artifact_strategy: ")
	builder.WriteString(plan.Strategy)
	if filenames := suggestedArtifactFilenames(userRequest, plan); len(filenames) > 0 {
		builder.WriteString("\n- Suggested filename(s): ")
		builder.WriteString(strings.Join(filenames, ", "))
	}
	for _, rule := range plan.Rules {
		builder.WriteString("\n- ")
		builder.WriteString(rule)
	}
	return builder.String()
}

func formatFinalSynthesisArtifactGuidance(userRequest string) string {
	plan := detectArtifactDeliveryPlan(userRequest)
	if !plan.WantsArtifact {
		return ""
	}
	var builder strings.Builder
	builder.WriteString("Final synthesis artifact contract:\n")
	builder.WriteString("- The original user request asks for a usable deliverable. If the final deliverable is not already present as a specialist artifact, create it from the specialist outputs during synthesis.\n")
	builder.WriteString("- For small text/code/data/report deliverables, return a result envelope with artifact_strategy=\"inline_content\" or \"multi_file_inline\" and artifacts[].content. Do not merely say \"here is the content for <filename>\" in prose.\n")
	builder.WriteString("- For projects, archives, and binary/large assets, preserve existing artifact download_url/id values from specialists. Do not invent download URLs or local paths.\n")
	builder.WriteString("- If source branches are research-only, merge their facts into the requested final file yourself using only the provided outputs.\n")
	builder.WriteString("- Inferred final deliverable kind: ")
	builder.WriteString(plan.Kind)
	builder.WriteString("; preferred strategy: ")
	builder.WriteString(plan.Strategy)
	if filenames := suggestedArtifactFilenames(userRequest, plan); len(filenames) > 0 {
		builder.WriteString("; suggested filename(s): ")
		builder.WriteString(strings.Join(filenames, ", "))
	}
	builder.WriteString(".")
	return builder.String()
}

func taskExplicitlyProducesArtifact(task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(task.Purpose + " " + task.Prompt))
	if value == "" {
		return false
	}
	if taskPurposeIsResearchOnly(task.Purpose) && containsAny(value, "only gather", "only collect", "for downstream", "source facts", "pros/cons for downstream") {
		return false
	}
	if containsAny(value,
		"create", "generate", "build", "write", "export", "save", "package", "zip", "upload", "deliverable", "artifact", "artifacts[]", "content_base64", "download_url",
		"สร้าง", "ทำไฟล์", "ทำเป็นไฟล์", "เขียน", "ส่งไฟล์", "zip",
	) {
		return true
	}
	if explicitArtifactFilename(task.Purpose) != "" && containsAny(value, "file", "artifact", "content", "return", "output", "ไฟล์", "ส่ง", "คืน") {
		return true
	}
	return false
}

func suggestedArtifactFilenames(userRequest string, plan artifactDeliveryPlan) []string {
	seen := map[string]bool{}
	var filenames []string
	if explicit := explicitArtifactFilename(userRequest); explicit != "" {
		filenames = append(filenames, explicit)
		seen[strings.ToLower(explicit)] = true
	}
	for _, filename := range plan.DefaultFiles {
		filename = strings.TrimSpace(filename)
		if filename == "" || seen[strings.ToLower(filename)] {
			continue
		}
		filenames = append(filenames, filename)
		seen[strings.ToLower(filename)] = true
	}
	return filenames
}

func extractArtifactUploadURL(instruction string) string {
	matches := regexp.MustCompile(`(?i)upload_url[^:]*:\s*(https?://[^\s,;)\]]+|/[^\s,;)\]]+)`).FindStringSubmatch(instruction)
	if len(matches) < 2 {
		return ""
	}
	return strings.Trim(strings.TrimSpace(matches[1]), `"'.,`)
}

func extractArtifactFormField(instruction string, field string) string {
	pattern := fmt.Sprintf(`(?i)%s="([^"]+)"`, regexp.QuoteMeta(field))
	matches := regexp.MustCompile(pattern).FindStringSubmatch(instruction)
	if len(matches) < 2 {
		return ""
	}
	return strings.TrimSpace(matches[1])
}

func expectedOutputContract(agent entity.Agent, task orchestrationTask, userRequest ...string) map[string]any {
	requestContext := ""
	if len(userRequest) > 0 {
		requestContext = userRequest[0]
	}
	contract := map[string]any{
		"preferred_envelope": map[string]any{
			"status":            "done|partial|error",
			"summary":           "short useful summary",
			"artifact_strategy": "none|inline_content|multi_file_inline|zip_upload|binary_upload",
			"data":              "structured task result when relevant",
			"artifacts": []map[string]string{{
				"path":           "...",
				"type":           "...",
				"mime_type":      "...",
				"purpose":        "...",
				"content":        "...",
				"download_url":   "...",
				"source_path":    "...",
				"preview":        "...",
				"how_to_run":     "...",
				"content_base64": "...",
			}},
			"errors":     []string{},
			"warnings":   []string{},
			"next_steps": []string{},
		},
		"must_be_usable_by_downstream_agents": true,
		"artifact_strategy_rules": []string{
			"none: ordinary research summaries, news digests, and analysis answers when the user did not ask to save a file",
			"inline_content: one small text/code file; include full content",
			"multi_file_inline: a few small text/code files; include each file as a separate artifact",
			"zip_upload: generated projects, folders, many files, explicit zip/archive requests, or large outputs; zip first then upload to the artifact bus",
			"binary_upload: non-text assets such as docx, pdf, images, archives; upload to the artifact bus",
			"content_base64 fallback: if upload_url is unreachable and the artifact is small enough, return content_base64 so backend can store it",
			"Do not zip ordinary Markdown/text reports, research summaries, or news digests unless the user explicitly asked for a zip, project, folder, archive, PDF/DOCX, or binary asset",
			"local filesystem paths alone are not deliverables",
		},
	}
	if taskWantsCodeArtifacts(agent, task) {
		contract["artifact_policy"] = "Return complete file contents for normal-sized code artifacts. Do not return only remote filesystem paths."
	}
	if taskWantsProjectBundle(agent, task) {
		contract["artifact_strategy"] = "zip_upload"
		contract["artifact_policy"] = "Create the project in a fresh clean directory, zip exactly one top-level project directory, upload the .zip to the backend artifact bus, and return the uploaded zip artifact with download_url plus a short manifest/tree_overview. If upload_url is unreachable and the zip is small enough for the response, return content_base64 for project.zip so the backend can store it. The zip must not contain the working directory, repo root, Downloads, home directory, unrelated sibling folders/files, node_modules, vendor, dist, build, .angular/cache, coverage, .git, package-lock.json created by installs, or generated dependency/cache files or folders. Do not run npm install/npm ci/ng build unless explicitly requested. If those files/folders exist, create a clean staging directory with only source/manifests instead of asking to delete recursively. Do not dump an entire large project into chat."
	} else if taskWantsMultiFileArtifacts(agent, task) {
		contract["artifact_strategy"] = "multi_file_inline"
	}
	if taskWantsStructuredData(agent, task) {
		contract["data_policy"] = "Return machine-readable structured data. If the request asks for a count, include that many records or explain the shortfall."
		if count := requestedRecordCount(task); count > 0 {
			contract["requested_record_count"] = count
		}
	}
	if taskWantsReview(agent, task) {
		contract["review_policy"] = "Include verdict, risks or issues, and concrete fixes/checks."
	}
	if plan := detectArtifactDeliveryPlan(strings.TrimSpace(requestContext + "\n" + task.Purpose + "\n" + task.Prompt)); plan.WantsArtifact {
		contract["natural_language_delivery"] = artifactDeliveryPlanMap(plan)
		if _, exists := contract["artifact_strategy"]; !exists && plan.Strategy != "" {
			contract["artifact_strategy"] = plan.Strategy
		}
	}
	return contract
}

func nonEmptyString(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

func directAgentMessages(agent entity.Agent, callerName string, round int, depth int, callID string, parentCallID string, userRequest string, task orchestrationTask, blackboardSnapshot string, artifactTransferInstruction string) []map[string]string {
	brief := agentRuntimeBrief(agent, callerName, round, depth, callID, parentCallID, task)
	contract := agentTaskContract(agent, callerName, round, depth, callID, parentCallID, userRequest, task, blackboardSnapshot, artifactTransferInstruction)
	systemPrompt := fmt.Sprintf(
		"%s\n\nOutput contract:\n- Focus only on the delegated task.\n- Treat the JSON task contract from the user message as the source of truth.\n- Return your final specialist result in plain text or the format explicitly requested by the task.\n- Prefer this result envelope when practical: {\"status\":\"done|partial|error\",\"summary\":\"short useful summary\",\"artifact_strategy\":\"none|inline_content|multi_file_inline|zip_upload|binary_upload\",\"data\":{},\"artifacts\":[{\"path\":\"...\",\"type\":\"...\",\"mime_type\":\"...\",\"purpose\":\"...\",\"content\":\"...\",\"content_base64\":\"...\",\"download_url\":\"...\",\"source_path\":\"...\",\"preview\":\"...\",\"how_to_run\":\"...\"}],\"errors\":[],\"warnings\":[],\"next_steps\":[]}.\n- Use status=partial when useful work was completed but some data/files/checks are missing; use status=error only when the result cannot be used downstream.\n- Include enough detail for downstream agents to use your result.\n- Do not mention internal routing unless it is needed to explain a failure.\n- Your final result will be written back to the shared workspace.\n- If you need a file from another agent, use its artifact download_url from the shared workspace.\n- If you create files or artifacts on your own server, move them through the backend artifact bus by returning full content, content_base64, or uploading the file; a local path alone is not transferable.\n- For normal-sized code deliverables such as HTML/CSS/JS, return the complete contents of each created file in content fields or fenced code blocks. Do not return only file paths.\n- For generated projects, folders, many source files, or binary/large assets, create a zip or asset file and upload it to the artifact bus; if upload_url is unreachable and the file is small enough, return content_base64 so backend can store it. Return the uploaded/stored artifact with download_url when available and a short manifest.\n- Do not package ordinary research summaries, news digests, or Markdown/text reports into a zip/archive unless the user explicitly asked for a zip, project, folder, archive, PDF/DOCX, or binary asset.\n- If upload fails and content_base64 is not practical, include a short preview, exact local path, attempted upload command, and error.\n- %s\n\nRole behavior:\nYou are %s, a specialist agent with role %q. Read the shared workspace before answering. If the shared workspace already contains the upstream data needed for your task, use it and do not fetch or scrape the same source again. Only do new research when the task explicitly asks for it or the workspace is clearly missing required facts.",
		brief,
		artifactTransferInstruction,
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
				"Task contract JSON:\n%s\n\n%s\n\nOriginal user request:\n%s\n\nShared workspace:\n%s\n\nDelegated purpose:\n%s\n\nTask:\n%s",
				contract,
				formatArtifactUploadURLReminder(artifactTransferInstruction),
				userRequest,
				blackboardSnapshot,
				task.Purpose,
				task.Prompt,
			),
		},
	}
}

func agentCallPlanMessages(agent entity.Agent, callableAgents []entity.Agent, callerName string, round int, depth int, callID string, parentCallID string, userRequest string, task orchestrationTask, blackboardSnapshot string, maxCalls int) []map[string]string {
	if maxCalls < 1 {
		maxCalls = defaultChildCallsPerAgent
	}
	brief := agentRuntimeBrief(agent, callerName, round, depth, callID, parentCallID, task)
	contract := agentTaskContract(agent, callerName, round, depth, callID, parentCallID, userRequest, task, blackboardSnapshot, "")
	return []map[string]string{
		{
			"role": "system",
			"content": fmt.Sprintf(
				"%s\n\nPlanning contract:\n- This step is only for deciding whether you need helper agents.\n- The backend will parse your JSON and perform any child calls; you do not directly contact other servers.\n- If no helper is needed, return an empty calls array and put your useful partial/final answer in answer.\n- If helper calls are needed, each call prompt must be self-contained and say exactly what output the helper should return.\n\nRole behavior:\nYou are %s, a specialist agent with role %q inside a controlled multi-agent network. Read the shared workspace first. If the shared workspace already contains the upstream data needed for your task, use it and do not fetch or scrape the same source again. You may ask other agents for help only when it materially improves your delegated task and the needed information is not already present.",
				brief,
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
- In each helper prompt, state the expected output format and what shared workspace data it should use.
- The backend/Hub will route helper outputs back to you; do not invent helper results.
- Current depth is %d of %d.

Task contract JSON:
%s

Shared workspace:
%s

Callable agent catalog:
%s

Original user request:
%s

Your delegated purpose:
%s

Your task:
%s`, maxCalls, depth, agentConfig(agent).MaxDepth, contract, blackboardSnapshot, agentCatalogJSON(callableAgents), userRequest, task.Purpose, task.Prompt),
		},
	}
}

func childSynthesisMessages(agent entity.Agent, callerName string, round int, depth int, callID string, parentCallID string, userRequest string, task orchestrationTask, draftAnswer string, childResults []specialistResult, blackboardSnapshot string, artifactTransferInstruction string) []map[string]string {
	brief := agentRuntimeBrief(agent, callerName, round, depth, callID, parentCallID, task)
	contract := agentTaskContract(agent, callerName, round, depth, callID, parentCallID, userRequest, task, blackboardSnapshot, artifactTransferInstruction)
	return []map[string]string{
		{
			"role": "system",
			"content": fmt.Sprintf(
				"%s\n\nSynthesis contract:\n- Helper outputs below are real returned results from backend-routed child calls.\n- Merge helper outputs with the shared workspace into your own final specialist result.\n- Prefer this result envelope when practical: {\"status\":\"done|partial|error\",\"summary\":\"short useful summary\",\"artifact_strategy\":\"none|inline_content|multi_file_inline|zip_upload|binary_upload\",\"data\":{},\"artifacts\":[{\"path\":\"...\",\"type\":\"...\",\"mime_type\":\"...\",\"purpose\":\"...\",\"content\":\"...\",\"content_base64\":\"...\",\"download_url\":\"...\",\"source_path\":\"...\",\"preview\":\"...\",\"how_to_run\":\"...\"}],\"errors\":[],\"warnings\":[],\"next_steps\":[]}.\n- If a helper failed, explain the limitation and use available successful results.\n- If you need a helper file, use its artifact download_url from the shared workspace.\n- If your final work creates files or artifacts on your server, move them through the backend artifact bus by returning full content, content_base64, or uploading the file; a local path alone is not transferable.\n- For normal-sized code deliverables such as HTML/CSS/JS, include the complete contents of each created file. Do not return only file paths.\n- For generated projects, folders, many source files, or binary/large assets, create a zip or asset file and upload it to the artifact bus; if upload_url is unreachable and the file is small enough, return content_base64 so backend can store it. Return the uploaded/stored artifact with download_url when available and a short manifest.\n- Do not package ordinary research summaries, news digests, or Markdown/text reports into a zip/archive unless the user explicitly asked for a zip, project, folder, archive, PDF/DOCX, or binary asset.\n- %s\n- Return only your final specialist result.\n\nRole behavior:\nYou are %s, a specialist agent with role %q.",
				brief,
				artifactTransferInstruction,
				agent.Name,
				agent.Role,
			),
		},
		{
			"role": "user",
			"content": fmt.Sprintf(
				"Task contract JSON:\n%s\n\n%s\n\nOriginal user request:\n%s\n\nShared workspace:\n%s\n\nYour delegated purpose:\n%s\n\nYour task:\n%s\n\nYour draft answer/context:\n%s\n\nHelper results:\n%s\n\nReturn only your final specialist result. Do not mention internal JSON.",
				contract,
				formatArtifactUploadURLReminder(artifactTransferInstruction),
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

func formatArtifactUploadURLReminder(instruction string) string {
	uploadURL := extractArtifactUploadURL(instruction)
	if uploadURL == "" {
		return "Artifact upload URL: not configured; use inline content for text/code artifacts."
	}
	return "Artifact upload URL (source of truth; do not guess another URL): " + uploadURL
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

func normalizeAgentOutput(content string) normalizedAgentOutput {
	trimmed := strings.TrimSpace(content)
	output := normalizedAgentOutput{
		Status:       "done",
		OriginalText: trimmed,
	}
	if trimmed == "" {
		output.Status = "error"
		output.Errors = append(output.Errors, "empty agent output")
		return output
	}
	if providerErr := providerFailureFromOutput(trimmed); providerErr != nil {
		output.Status = "error"
		output.Errors = append(output.Errors, providerErr.Error())
		return output
	}

	var parsed map[string]any
	parseSource := trimmed
	if err := json.Unmarshal([]byte(parseSource), &parsed); err != nil {
		parseSource = extractJSONObject(trimmed)
		if err := json.Unmarshal([]byte(parseSource), &parsed); err != nil {
			output.Summary = truncateRunes(trimmed, 800)
			output.Artifacts = extractFencedCodeArtifacts(trimmed)
			if len(output.Artifacts) > 0 {
				output.Summary = fmt.Sprintf("%d artifact(s) returned", len(output.Artifacts))
				output.HasFileBodies = true
			}
			return output
		}
	}

	output.Structured = true
	if status := normalizeAgentStatus(stringFromAny(parsed, "status")); status != "" {
		output.Status = status
	}
	output.ArtifactStrategy = strings.ToLower(strings.TrimSpace(stringFromAny(parsed, "artifact_strategy")))
	output.Summary = nonEmptyString(
		stringFromAny(parsed, "summary"),
		stringFromAny(parsed, "answer"),
		stringFromAny(parsed, "result_summary"),
		stringFromAny(parsed, "message"),
	)
	output.Errors = append(output.Errors, stringSliceFromAny(parsed["errors"])...)
	if singleError := stringFromAny(parsed, "error"); singleError != "" {
		output.Errors = append(output.Errors, singleError)
	}
	output.Warnings = append(output.Warnings, stringSliceFromAny(parsed["warnings"])...)
	output.NextSteps = append(output.NextSteps, stringSliceFromAny(parsed["next_steps"])...)

	output.Artifacts = append(output.Artifacts, artifactsFromAny(parsed["artifacts"])...)
	output.Artifacts = append(output.Artifacts, artifactsFromAny(parsed["artifact_manifest"])...)
	output.Artifacts = append(output.Artifacts, artifactsFromAny(parsed["files"])...)
	if len(output.Artifacts) == 0 {
		output.Artifacts = append(output.Artifacts, artifactsFromAny(parsed)...)
	}
	if len(output.Artifacts) == 0 {
		output.Artifacts = append(output.Artifacts, extractDownloadURLArtifacts(trimmed, parsed)...)
	}
	if len(output.Artifacts) == 0 {
		output.Artifacts = append(output.Artifacts, extractFencedCodeArtifacts(trimmed)...)
	}
	if len(output.Artifacts) > 0 {
		for i := range output.Artifacts {
			if output.Artifacts[i].HowToRun == "" {
				output.Artifacts[i].HowToRun = stringFromAny(parsed, "how_to_run")
			}
			if strings.TrimSpace(output.Artifacts[i].Content) != "" || strings.TrimSpace(output.Artifacts[i].ContentBase64) != "" || strings.TrimSpace(output.Artifacts[i].DownloadURL) != "" || strings.TrimSpace(output.Artifacts[i].ID) != "" {
				output.HasFileBodies = true
			}
		}
	}

	output.DataKind, output.DataRecords, output.DataSamples = detectStructuredRecords(parsed)
	if output.Summary == "" {
		switch {
		case len(output.Artifacts) > 0:
			output.Summary = fmt.Sprintf("%d artifact(s) returned", len(output.Artifacts))
		case output.DataRecords > 0:
			output.Summary = fmt.Sprintf("%d %s record(s) returned", output.DataRecords, nonEmptyString(output.DataKind, "data"))
		default:
			output.Summary = "Structured result returned"
		}
	}
	if len(output.Errors) > 0 && output.Status == "done" {
		if output.Summary != "" || len(output.Artifacts) > 0 || output.DataRecords > 0 {
			output.Status = "partial"
		} else {
			output.Status = "error"
		}
	}
	return output
}

func normalizeAgentStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "done", "ok", "success", "successful", "completed", "complete":
		return "done"
	case "partial", "warning", "incomplete", "degraded":
		return "partial"
	case "error", "failed", "failure", "blocked":
		return "error"
	case "skipped", "cancelled", "paused":
		return strings.ToLower(strings.TrimSpace(status))
	default:
		return ""
	}
}

func assessAgentOutput(agent entity.Agent, task orchestrationTask, content string) agentOutputAssessment {
	normalized := normalizeAgentOutput(content)
	assessment := agentOutputAssessment{
		Status:   normalized.Status,
		Summary:  normalized.Summary,
		Warnings: append([]string{}, normalized.Warnings...),
		Errors:   append([]string{}, normalized.Errors...),
	}
	if assessment.Status == "" {
		assessment.Status = "done"
	}
	if assessment.Status == "error" {
		if len(assessment.Errors) == 0 {
			assessment.Errors = append(assessment.Errors, "agent reported error status")
		}
		return assessment
	}

	context := outputQualityContext{Agent: agent, Task: task, Output: normalized, Content: content}
	for _, rule := range outputQualityRules() {
		if rule.Applies != nil && !rule.Applies(context) {
			continue
		}
		result := rule.Evaluate(context)
		assessment = mergeQualityRuleResult(assessment, result)
	}

	if len(assessment.Warnings) > 0 && assessment.Status == "done" {
		assessment.Status = "partial"
	}
	return assessment
}

func outputQualityRules() []outputQualityRule {
	return []outputQualityRule{
		{
			Name:    "code_artifacts",
			Applies: func(ctx outputQualityContext) bool { return taskWantsCodeArtifacts(ctx.Agent, ctx.Task) },
			Evaluate: func(ctx outputQualityContext) qualityRuleResult {
				if len(ctx.Output.Artifacts) == 0 && !looksLikeCodeDeliverable(ctx.Content) {
					return qualityRuleResult{Status: "partial", Warnings: []string{"code/file task returned no artifact manifest or code block"}}
				}
				if len(ctx.Output.Artifacts) > 0 && !ctx.Output.HasFileBodies {
					return qualityRuleResult{Status: "partial", Warnings: []string{"artifact paths were returned without file contents; backend cannot read remote agent filesystem automatically"}}
				}
				return qualityRuleResult{}
			},
		},
		{
			Name:    "project_bundle_artifact",
			Applies: func(ctx outputQualityContext) bool { return taskWantsProjectBundle(ctx.Agent, ctx.Task) },
			Evaluate: func(ctx outputQualityContext) qualityRuleResult {
				if outputHasUploadedArchive(ctx.Output) {
					if issue := projectArchiveCleanlinessIssue(ctx.Output); issue != "" {
						return qualityRuleResult{Status: "error", Errors: []string{issue}}
					}
					return qualityRuleResult{}
				}
				return qualityRuleResult{Status: "partial", Warnings: []string{"project-style task should return an uploaded zip/archive artifact with download_url"}}
			},
		},
		{
			Name:    "structured_data_count",
			Applies: func(ctx outputQualityContext) bool { return taskWantsStructuredData(ctx.Agent, ctx.Task) },
			Evaluate: func(ctx outputQualityContext) qualityRuleResult {
				requestedCount := requestedRecordCount(ctx.Task)
				if requestedCount < 5 {
					return qualityRuleResult{}
				}
				switch {
				case ctx.Output.DataRecords > 0 && ctx.Output.DataRecords < requestedCount:
					return qualityRuleResult{Status: "partial", Warnings: []string{fmt.Sprintf("structured data task appears to need about %d records but returned %d detectable record(s)", requestedCount, ctx.Output.DataRecords)}}
				case ctx.Output.Structured && ctx.Output.DataRecords == 0:
					return qualityRuleResult{Status: "partial", Warnings: []string{"structured data task did not expose a detectable records/items/results array for downstream agents"}}
				default:
					return qualityRuleResult{}
				}
			},
		},
		{
			Name:    "review_detail",
			Applies: func(ctx outputQualityContext) bool { return taskWantsReview(ctx.Agent, ctx.Task) },
			Evaluate: func(ctx outputQualityContext) qualityRuleResult {
				text := strings.TrimSpace(ctx.Output.Summary + "\n" + ctx.Output.OriginalText)
				if len([]rune(text)) < 80 {
					return qualityRuleResult{Status: "partial", Warnings: []string{"review task returned too little detail for downstream use"}}
				}
				lower := strings.ToLower(text)
				if !containsAny(lower, "verdict", "risk", "issue", "pass", "fail", "recommend", "fix", "check", "ตรวจ", "ปัญหา", "แนะนำ") {
					return qualityRuleResult{Status: "partial", Warnings: []string{"review task should include a verdict plus concrete risks/issues or checks"}}
				}
				return qualityRuleResult{}
			},
		},
	}
}

func mergeQualityRuleResult(assessment agentOutputAssessment, result qualityRuleResult) agentOutputAssessment {
	assessment.Warnings = append(assessment.Warnings, result.Warnings...)
	assessment.Errors = append(assessment.Errors, result.Errors...)
	switch normalizeAgentStatus(result.Status) {
	case "error":
		assessment.Status = "error"
	case "partial":
		if assessment.Status != "error" {
			assessment.Status = "partial"
		}
	}
	if len(result.Errors) > 0 {
		assessment.Status = "error"
	}
	return assessment
}

func outputHasUploadedArchive(output normalizedAgentOutput) bool {
	for _, artifact := range output.Artifacts {
		value := strings.ToLower(strings.TrimSpace(artifact.Type + " " + artifact.MIMEType + " " + artifact.Path + " " + artifact.DownloadURL + " " + artifact.ID))
		if containsAny(value, "zip", ".zip", "tar", ".tar", "tgz", ".tgz", "archive") && (strings.TrimSpace(artifact.DownloadURL) != "" || strings.TrimSpace(artifact.ID) != "") {
			return true
		}
	}
	return false
}

func projectArchiveCleanlinessIssue(output normalizedAgentOutput) string {
	text := strings.ToLower(strings.TrimSpace(output.OriginalText + "\n" + strings.Join(output.Warnings, "\n")))
	if containsAny(text,
		"zipped working directory",
		"zipped parent directory",
		"zip the working directory",
		"zip the parent directory",
		"repo root",
		"repository root",
		"unrelated sibling",
		"pre-existing root",
		"ไฟล์/โฟลเดอร์เพิ่มเติมจากเทมเพลตเดิม",
		"ไฟล์ส่วนเกิน",
		"โฟลเดอร์เพิ่มเติม",
		"ลบแบบ recursive",
		"delete recursively",
	) {
		return "project archive appears to include unrelated workspace/root files; create a clean temp project directory and zip exactly one top-level project folder"
	}
	if containsAny(text, "package-lock.json") && containsAny(text, "delete", "remove") {
		return "project task tried to clean dependency/build output after creating it; create a fresh source-only staging directory instead of asking to delete generated lockfiles or build artifacts"
	}
	if containsAny(text, "node_modules", ".angular/cache", "npm install", "npm ci", "ng build") && containsAny(text, "delete", "ลบ", "remove") {
		return "project task tried to clean dependency/build output after creating it; create a fresh source-only staging directory instead of asking to delete node_modules or build artifacts"
	}

	var parsed map[string]any
	parseSource := output.OriginalText
	if err := json.Unmarshal([]byte(parseSource), &parsed); err != nil {
		parseSource = extractJSONObject(output.OriginalText)
		_ = json.Unmarshal([]byte(parseSource), &parsed)
	}
	if len(parsed) == 0 {
		return ""
	}
	tree := stringSliceFromAny(parsed["tree_overview"])
	if len(tree) == 0 {
		if data, ok := parsed["data"].(map[string]any); ok {
			tree = stringSliceFromAny(data["tree_overview"])
		}
	}
	if len(tree) == 0 {
		return ""
	}
	if entry := firstForbiddenProjectArchiveEntry(tree); entry != "" {
		return fmt.Sprintf("project archive manifest includes generated dependency/build artifact %q; create a source-only archive without node_modules, dist, build, caches, or VCS metadata", entry)
	}
	roots := topLevelArchiveEntries(tree)
	if len(roots) > 1 {
		return fmt.Sprintf("project archive manifest has multiple top-level entries (%s); archive must contain exactly one clean project root directory", strings.Join(roots, ", "))
	}
	return ""
}

func firstForbiddenProjectArchiveEntry(tree []string) string {
	for _, item := range tree {
		value := strings.ToLower(strings.TrimSpace(strings.ReplaceAll(item, "\\", "/")))
		value = strings.Trim(value, " \t\r\n/")
		if value == "" {
			continue
		}
		for _, marker := range []string{
			"/node_modules/",
			"/vendor/",
			"/dist/",
			"/build/",
			"/coverage/",
			"/.angular/cache/",
			"/.git/",
			"/package-lock.json/",
		} {
			if strings.Contains("/"+value+"/", marker) {
				return item
			}
		}
	}
	return ""
}

func topLevelArchiveEntries(tree []string) []string {
	seen := map[string]bool{}
	roots := make([]string, 0, len(tree))
	for _, item := range tree {
		value := strings.TrimSpace(strings.ReplaceAll(item, "\\", "/"))
		value = strings.TrimLeft(value, "./")
		value = strings.Trim(value, " \t\r\n")
		if value == "" {
			continue
		}
		value = strings.TrimPrefix(value, "/")
		value = strings.TrimSuffix(value, "/")
		if value == "" {
			continue
		}
		root := strings.Split(value, "/")[0]
		root = strings.TrimSpace(root)
		if root == "" || seen[root] {
			continue
		}
		seen[root] = true
		roots = append(roots, root)
	}
	sort.Strings(roots)
	return roots
}

func taskWantsCodeArtifacts(agent entity.Agent, task orchestrationTask) bool {
	role := strings.ToLower(agent.Role)
	value := strings.ToLower(strings.TrimSpace(agent.Role + " " + task.Purpose + " " + task.Prompt))
	if !strings.Contains(role, "coder") && !strings.Contains(role, "developer") && !strings.Contains(role, "engineer") {
		return false
	}
	if taskPurposeIsResearchOnly(task.Purpose) {
		return false
	}
	if containsAny(value,
		"html", "css", "javascript", " js", "landing page", "website", "web page", "เว็บ", "หน้าเว็บ", "ไฟล์", "file", "artifact",
	) {
		return true
	}
	return containsAny(value, "project", "repo", "repository", "scaffold", "boilerplate", "golang", "angular", "react", "frontend", "backend", "full-stack", "fullstack")
}

func taskPurposeIsResearchOnly(purpose string) bool {
	value := strings.ToLower(strings.TrimSpace(purpose))
	if value == "" {
		return false
	}
	if !containsAny(value, "research", "gather", "collect", "find", "analyze", "analyse", "compare", "pros", "cons", "tradeoff", "summary") {
		return false
	}
	return !containsAny(value, "create", "generate", "build", "write", "package", "zip", "upload", "artifact", "file", ".html", ".css", ".js", ".json", ".csv", ".md")
}

func taskWantsMultiFileArtifacts(agent entity.Agent, task orchestrationTask) bool {
	if !taskWantsCodeArtifacts(agent, task) {
		return false
	}
	value := strings.ToLower(strings.TrimSpace(task.Purpose + " " + task.Prompt))
	return containsAny(value,
		"html,css,js", "html css js", "html/css/js", "css", "javascript", " js", "multiple files", "separate files",
		"multi-file", "multifile", "frontend files", "source files", "หลายไฟล์", "แยกไฟล์",
	)
}

func taskWantsProjectBundle(agent entity.Agent, task orchestrationTask) bool {
	if !taskWantsCodeArtifacts(agent, task) {
		return false
	}
	value := strings.ToLower(strings.TrimSpace(agent.Role + " " + task.Purpose + " " + task.Prompt))
	if taskForbidsProjectBundle(value) || taskClearlyWantsSingleTextFile(value) {
		return false
	}
	projectSignal := containsAny(value,
		"project", "repo", "repository", "scaffold", "boilerplate", "full-stack", "fullstack", "application",
		"golang", " go ", "gin", "fiber", "angular", "react", "next.js", "nextjs", "vite", "node", "express",
		"folder", "directory", "source tree", "backend", "frontend", "หลายโฟลเดอร์", "ทั้งโปรเจกต์", "โปรเจกต์",
	)
	archiveProjectSignal := containsAny(value, "project.zip", "source archive", "source tree zip", "zip the project", "zip project")
	return projectSignal || archiveProjectSignal
}

func taskForbidsProjectBundle(value string) bool {
	return containsAny(value,
		"do not create/upload zip or project",
		"do not create or upload zip",
		"do not create zip",
		"do not upload zip",
		"do not zip",
		"no zip",
		"not zip",
		"not a project",
		"not a source project",
		"not project",
		"without zip",
		"ไม่ต้อง zip",
		"ไม่เอา zip",
	)
}

func taskClearlyWantsSingleTextFile(value string) bool {
	singleFileSignal := containsAny(value,
		"single self-contained",
		"single html file",
		"single file",
		"one html file",
		"one file",
		"ไฟล์เดียว",
	)
	namedTextFileSignal := containsAny(value,
		".html", ".css", ".js", ".ts", ".json", ".csv", ".md", ".txt", ".xml", ".yaml", ".yml", ".go", ".py", ".sql",
	)
	if singleFileSignal && namedTextFileSignal {
		return true
	}
	return namedTextFileSignal && containsAny(value, "hello.html", "index.html", "styles.css", "script.js", "scientists.json", "data.csv", "report.md")
}

func taskWantsStructuredData(agent entity.Agent, task orchestrationTask) bool {
	role := strings.ToLower(strings.TrimSpace(agent.Role))
	if taskWantsCodeArtifacts(agent, task) && containsAny(role, "coder", "developer", "engineer") {
		return false
	}
	value := strings.ToLower(strings.TrimSpace(task.Purpose + " " + task.Prompt))
	return containsAny(role, "researcher", "analyst", "data") || containsAny(value,
		"dataset", "records", "items", "list", "extract", "collect", "research", "top ",
		"รายการ", "รายชื่อ", "อันดับ", "รวบรวม", "ค้นหา",
	)
}

func taskWantsReview(agent entity.Agent, task orchestrationTask) bool {
	value := strings.ToLower(strings.TrimSpace(agent.Role + " " + agent.Name + " " + task.Purpose + " " + task.Prompt))
	return containsAny(value, "review", "reviewer", "qa", "critic", "critique", "verify", "validate", "audit", "ตรวจ", "รีวิว", "วิจารณ์", "ตรวจสอบ")
}

func detectArtifactDeliveryPlan(text string) artifactDeliveryPlan {
	value := strings.ToLower(strings.TrimSpace(text))
	if value == "" {
		return artifactDeliveryPlan{}
	}
	action := containsAny(value,
		"create", "build", "make", "generate", "scaffold", "write", "export", "save", "download",
		"สร้าง", "ทำ", "โหลด", "ส่ง", "ขอ",
	)
	fileSignal := containsAny(value,
		"file", "artifact", "download", "export", ".html", ".css", ".js", ".json", ".csv", ".md", ".pdf", ".docx", ".xlsx", ".zip",
		"ไฟล์", "โหลด",
	)
	projectSignal := containsAny(value,
		"project", "repo", "repository", "scaffold", "boilerplate", "full-stack", "fullstack", "source tree",
		"golang project", "go project", "go+", "go +", "angular", "react", "next.js", "nextjs", "vite", "node", "express",
		"frontend project", "backend project", "api project", "folder", "directory",
		"โปรเจกต์", "โปรเจค", "โฟลเดอร์",
	)
	if !projectSignal && containsAny(value, "backend", "api server", "http server") && containsAny(value, "create", "build", "scaffold", "generate", "สร้าง") && !containsAny(value, "compare", "comparison", "เปรียบเทียบ") {
		projectSignal = true
	}
	if projectSignal && (action || fileSignal) {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "zip_upload",
			Kind:          "project_bundle",
			DefaultFiles:  []string{"project.zip"},
			Rules: []string{
				"Create a clean project folder and deliver it as one downloadable zip.",
				"The zip must contain exactly one top-level project directory.",
				"Include README/run instructions when useful.",
				"Do not include node_modules, dist, build, .angular/cache, .git, or unrelated old folders.",
			},
		}
	}
	multiWebSignal := containsAny(value,
		"html css js", "html, css, js", "html,css,js", "html/css/js", "separate html", "separate files", "multi-file", "multiple files",
		"แยกไฟล์", "หลายไฟล์",
	)
	if multiWebSignal && (action || fileSignal) {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "multi_file_inline",
			Kind:          "static_web_files",
			DefaultFiles:  []string{"index.html", "styles.css", "script.js"},
			Rules: []string{
				"Return each small text/code file as its own artifact with complete content.",
				"Do not zip a tiny static website unless there are many files or binary assets.",
			},
		}
	}
	webSignal := containsAny(value,
		"landing page", "website", "web page", "webpage", "static site", "html", "css", "javascript", "frontend page",
		"เว็บ", "หน้าเว็บ",
	)
	if webSignal && (action || fileSignal) {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "inline_content",
			Kind:          "single_web_file",
			DefaultFiles:  []string{"index.html"},
			Rules: []string{
				"Default to a self-contained HTML file unless the user asks for separated files or a framework project.",
				"Return complete file content, not a local path.",
			},
		}
	}
	binarySignal := containsAny(value,
		"pdf", "docx", "xlsx", "pptx", "png", "jpg", "jpeg", "webp", "gif", "image", "logo", "zip", "archive",
		"รูป", "ภาพ",
	)
	if binarySignal && (action || fileSignal) {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "binary_upload",
			Kind:          "binary_or_archive_file",
			Rules: []string{
				"Use direct upload for generated binary files when possible.",
				"If upload is unreachable and the file is small enough, return content_base64 so the backend can store it.",
			},
		}
	}
	dataSignal := containsAny(value,
		"csv", "json", "xlsx", "spreadsheet", "table", "dataset", "records", "list", "export data",
		"ตาราง", "ข้อมูล", "รายชื่อ",
	)
	dataFileRequested := fileSignal || containsAny(value,
		"csv", "json", "xlsx", "spreadsheet", "table", "export", "download", "as a file", "as file",
		"ตาราง", "เป็นไฟล์", "โหลด",
	)
	if dataSignal && dataFileRequested && (action || containsAny(value, "research", "collect", "extract", "find", "หา", "รวบรวม")) {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "inline_content",
			Kind:          "data_file",
			DefaultFiles:  []string{"data.json"},
			Rules: []string{
				"Return structured data in the response and provide a downloadable JSON/CSV artifact when that helps the user reuse it.",
				"Use CSV for simple tables and JSON for nested records.",
			},
		}
	}
	reportSignal := containsAny(value,
		"report", "markdown", "md", "document", "summary file", "write-up",
		"รายงาน", "สรุป", "เอกสาร",
	)
	if reportSignal && (action || fileSignal) {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "inline_content",
			Kind:          "report_file",
			DefaultFiles:  []string{"report.md"},
			Rules: []string{
				"Default to Markdown for text reports unless the user specifically asks for PDF/DOCX.",
				"Return complete report content as an artifact.",
			},
		}
	}
	if fileSignal && action {
		return artifactDeliveryPlan{
			WantsArtifact: true,
			Strategy:      "inline_content",
			Kind:          "generic_file",
			DefaultFiles:  []string{"artifact.txt"},
			Rules: []string{
				"Choose the simplest useful file type from the user's wording.",
				"Return complete content for text files; use upload/content_base64 for binary files.",
			},
		}
	}
	return artifactDeliveryPlan{}
}

func requestedRecordCount(task orchestrationTask) int {
	text := strings.TrimSpace(task.Purpose + "\n" + task.Prompt)
	if text == "" {
		return 0
	}
	patterns := []*regexp.Regexp{
		regexp.MustCompile(`(?i)(?:top|first|at\s+least|around|about)?\s*(\d{1,4})\s*(?:records?|items?|people|scientists?|artists?|entries|rows|รายชื่อ|รายการ|อันดับ|คน|ราย)`),
		regexp.MustCompile(`(?i)(?:top|first|at\s+least|around|about)\s+(\d{1,4})`),
		regexp.MustCompile(`(?:สัก|ประมาณ|อย่างน้อย)\s*(\d{1,4})`),
	}
	for _, pattern := range patterns {
		match := pattern.FindStringSubmatch(text)
		if len(match) < 2 {
			continue
		}
		count, err := strconv.Atoi(match[1])
		if err == nil && count > 0 && count <= 5000 {
			return count
		}
	}
	return 0
}

func looksLikeCodeDeliverable(content string) bool {
	lower := strings.ToLower(content)
	return strings.Contains(lower, "```html") ||
		strings.Contains(lower, "```css") ||
		strings.Contains(lower, "```js") ||
		strings.Contains(lower, "<!doctype html") ||
		strings.Contains(lower, "<html")
}

func containsAny(value string, hints ...string) bool {
	for _, hint := range hints {
		if strings.Contains(value, hint) {
			return true
		}
	}
	return false
}

func stringFromAny(values map[string]any, key string) string {
	value, _ := values[key].(string)
	return strings.TrimSpace(value)
}

func int64FromAny(values map[string]any, key string) int64 {
	value, ok := values[key]
	if !ok {
		return 0
	}
	switch typed := value.(type) {
	case float64:
		return int64(typed)
	case int:
		return int64(typed)
	case int64:
		return typed
	case json.Number:
		parsed, _ := typed.Int64()
		return parsed
	case string:
		parsed, _ := strconv.ParseInt(strings.TrimSpace(typed), 10, 64)
		return parsed
	default:
		return 0
	}
}

func stringSliceFromAny(value any) []string {
	switch typed := value.(type) {
	case []string:
		return typed
	case []any:
		items := make([]string, 0, len(typed))
		for _, item := range typed {
			if text, ok := item.(string); ok && strings.TrimSpace(text) != "" {
				items = append(items, strings.TrimSpace(text))
			}
		}
		return items
	case string:
		if strings.TrimSpace(typed) != "" {
			return []string{strings.TrimSpace(typed)}
		}
	}
	return nil
}

func enrichArtifactOutput(content string, contextText string) string {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		return content
	}
	if providerFailureFromOutput(trimmed) != nil {
		return content
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
		extracted := extractJSONObject(trimmed)
		if extracted == "" || extracted == trimmed {
			if artifact, ok := plainTextArtifactFromAnswer(trimmed, contextText); ok {
				return marshalInlineArtifactEnvelope(artifact, content)
			}
			return content
		}
		if err := json.Unmarshal([]byte(extracted), &parsed); err != nil {
			if artifact, ok := plainTextArtifactFromAnswer(trimmed, contextText); ok {
				return marshalInlineArtifactEnvelope(artifact, content)
			}
			return content
		}
	}
	if !enrichArtifactMapsInValue(parsed, contextText) {
		return content
	}
	data, err := json.Marshal(parsed)
	if err != nil {
		return content
	}
	return string(data)
}

func finalSynthesisArtifactAnswerShouldPersist(original string, enriched string, userRequest string) bool {
	if strings.TrimSpace(original) == strings.TrimSpace(enriched) {
		return false
	}
	return finalArtifactAnswerHasInlineArtifact(enriched, userRequest)
}

func finalArtifactAnswerHasInlineArtifact(answer string, userRequest string) bool {
	if !userLikelyWantsArtifactContent(userRequest) {
		return false
	}
	normalized := normalizeAgentOutput(answer)
	for _, artifact := range normalized.Artifacts {
		if artifactContentLooksLikeFailure(artifact) {
			continue
		}
		if strings.TrimSpace(artifact.Content) != "" || strings.TrimSpace(artifact.ContentBase64) != "" {
			return true
		}
	}
	return false
}

func artifactContentLooksLikeFailure(artifact agentArtifact) bool {
	content := strings.TrimSpace(artifactInlineTextContent(artifact))
	if content == "" {
		return false
	}
	return providerFailureFromOutput(content) != nil || outputLooksLikeRetrievalFailure(strings.ToLower(content))
}

func finalAnswerLooksLikeArtifactEnvelope(answer string, userRequest string) bool {
	if !finalArtifactAnswerHasInlineArtifact(answer, userRequest) {
		return false
	}
	trimmed := strings.TrimSpace(answer)
	if !strings.HasPrefix(trimmed, "{") {
		return false
	}
	var parsed map[string]any
	return json.Unmarshal([]byte(trimmed), &parsed) == nil
}

func plainTextArtifactFromAnswer(answer string, contextText string) (agentArtifact, bool) {
	filename := explicitArtifactFilename(contextText)
	if filename == "" {
		plan := detectArtifactDeliveryPlan(contextText)
		if !plan.WantsArtifact || len(plan.DefaultFiles) == 0 {
			return agentArtifact{}, false
		}
		filename = plan.DefaultFiles[0]
	}
	if !filenameIsTextArtifact(filename) {
		return agentArtifact{}, false
	}
	artifactType := artifactTypeFromFilename(filename)
	body := plainArtifactBody(answer, filename, artifactType)
	if !plainArtifactBodyMatchesType(body, filename, artifactType) {
		return agentArtifact{}, false
	}
	return agentArtifact{
		Path:    filename,
		Type:    artifactType,
		Purpose: "final answer converted to requested file artifact",
		Content: body,
	}, true
}

func marshalInlineArtifactEnvelope(artifact agentArtifact, fallback string) string {
	data, err := json.Marshal(map[string]any{
		"status":            "done",
		"summary":           "1 artifact(s) returned",
		"artifact_strategy": "inline_content",
		"artifacts":         []agentArtifact{artifact},
	})
	if err != nil {
		return fallback
	}
	return string(data)
}

func explicitArtifactFilename(text string) string {
	filenamePattern := regexp.MustCompile(`(?i)([A-Za-z0-9._-]+\.(html|htm|css|js|mjs|cjs|ts|json|csv|md|markdown|txt|go|py|java|kt))`)
	return filenamePattern.FindString(strings.TrimSpace(text))
}

func filenameIsTextArtifact(filename string) bool {
	switch filenameExtension(filename) {
	case ".html", ".htm", ".css", ".js", ".mjs", ".cjs", ".ts", ".json", ".csv", ".md", ".markdown", ".txt", ".go", ".py", ".java", ".kt":
		return true
	default:
		return false
	}
}

func artifactTypeFromFilename(filename string) string {
	switch filenameExtension(filename) {
	case ".html", ".htm":
		return "html"
	case ".css":
		return "css"
	case ".js", ".mjs", ".cjs":
		return "javascript"
	case ".ts":
		return "typescript"
	case ".json":
		return "json"
	case ".csv":
		return "csv"
	case ".md", ".markdown":
		return "markdown"
	case ".txt":
		return "text"
	default:
		return "code"
	}
}

func filenameExtension(filename string) string {
	filename = strings.ToLower(strings.TrimSpace(filename))
	dot := strings.LastIndex(filename, ".")
	if dot < 0 {
		return ""
	}
	return filename[dot:]
}

func plainArtifactBody(answer string, filename string, artifactType string) string {
	body := trimPlainArtifactPreamble(answer, filename)
	if language, unwrapped, ok := unwrapSingleOuterFence(body); ok {
		if fenceType := normalizeFenceArtifactType(language, unwrapped); fenceType == "" || fenceType == artifactType || artifactType == "code" {
			body = unwrapped
		}
	}
	if artifactType != "markdown" && artifactType != "text" {
		for _, artifact := range extractFencedCodeArtifacts(answer) {
			if strings.EqualFold(artifact.Path, filename) || artifact.Type == artifactType || artifactType == "code" {
				return strings.TrimSpace(artifact.Content)
			}
		}
	}
	return strings.TrimSpace(body)
}

func trimPlainArtifactPreamble(answer string, filename string) string {
	text := strings.TrimSpace(answer)
	if text == "" || strings.TrimSpace(filename) == "" {
		return text
	}
	lines := strings.Split(text, "\n")
	lowerFilename := strings.ToLower(filename)
	limit := len(lines)
	if limit > 8 {
		limit = 8
	}
	for i := 0; i < limit; i++ {
		line := strings.TrimSpace(lines[i])
		lowerLine := strings.ToLower(line)
		index := strings.Index(lowerLine, lowerFilename)
		if index < 0 {
			continue
		}
		tail := ""
		if index+len(filename) <= len(line) {
			tail = strings.TrimSpace(line[index+len(filename):])
			tail = strings.TrimLeft(tail, " \t:-—–：")
		}
		rest := strings.TrimSpace(strings.Join(lines[i+1:], "\n"))
		if rest != "" {
			return rest
		}
		if tail != "" {
			return tail
		}
	}
	return text
}

func unwrapSingleOuterFence(text string) (string, string, bool) {
	pattern := regexp.MustCompile("(?s)^```([A-Za-z0-9_+.-]*)\\s*\\n(.*?)\\n```\\s*$")
	match := pattern.FindStringSubmatch(strings.TrimSpace(text))
	if len(match) != 3 {
		return "", "", false
	}
	return strings.ToLower(strings.TrimSpace(match[1])), strings.TrimSpace(match[2]), true
}

func plainArtifactBodyMatchesType(body string, filename string, artifactType string) bool {
	body = strings.TrimSpace(body)
	if body == "" {
		return false
	}
	lower := strings.ToLower(body)
	switch artifactType {
	case "html":
		return containsAny(lower, "<!doctype html", "<html", "<body")
	case "css":
		return strings.Contains(body, "{") && strings.Contains(body, "}")
	case "javascript", "typescript":
		return containsAny(lower, "const ", "let ", "var ", "function", "=>", "document.", "export ", "import ")
	case "json":
		return json.Valid([]byte(body))
	case "csv":
		return strings.Contains(body, ",") && strings.Contains(body, "\n")
	case "markdown", "text", "code":
		return true
	default:
		return filenameIsTextArtifact(filename)
	}
}

func enrichArtifactMapsInValue(value any, contextText string) bool {
	switch typed := value.(type) {
	case map[string]any:
		changed := false
		for _, key := range []string{"artifacts", "files", "artifact_manifest", "outputs", "reports", "datasets"} {
			if nested, ok := typed[key]; ok {
				if enrichArtifactMapsInValue(nested, contextText) {
					changed = true
				}
			}
		}
		if artifactHasTransferablePayloadFromMap(typed) && enrichSingleArtifactMap(typed, contextText) {
			changed = true
		}
		return changed
	case []any:
		changed := false
		for _, item := range typed {
			if enrichArtifactMapsInValue(item, contextText) {
				changed = true
			}
		}
		return changed
	default:
		return false
	}
}

func artifactHasTransferablePayloadFromMap(item map[string]any) bool {
	artifact, ok := artifactFromAny(item)
	return ok && artifactHasTransferablePayload(artifact)
}

func enrichSingleArtifactMap(item map[string]any, contextText string) bool {
	artifact, ok := artifactFromAny(item)
	if !ok {
		return false
	}
	changed := false
	if strings.TrimSpace(artifact.Type) == "" {
		if inferred := inferArtifactType(artifact, item); inferred != "" {
			item["type"] = inferred
			artifact.Type = inferred
			changed = true
		}
	}
	if strings.TrimSpace(artifact.Path) == "" {
		if filename := requestedArtifactFilename(contextText, artifact.Type, artifact.Content); filename != "" {
			item["path"] = filename
			changed = true
		}
	}
	return changed
}

func requestedArtifactFilename(contextText string, artifactType string, content string) string {
	filenamePattern := regexp.MustCompile(`(?i)([A-Za-z0-9._-]+\.(html|htm|css|js|mjs|cjs|ts|json|csv|md|markdown|txt|go|py|java|kt|zip|pdf|docx|xlsx|png|jpg|jpeg|webp|gif))`)
	if match := filenamePattern.FindString(strings.TrimSpace(contextText)); match != "" {
		return match
	}
	if plan := detectArtifactDeliveryPlan(contextText); plan.WantsArtifact && len(plan.DefaultFiles) > 0 {
		return plan.DefaultFiles[0]
	}
	inferredType := strings.TrimSpace(artifactType)
	if inferredType == "" {
		inferredType = normalizeFenceArtifactType("", content)
	}
	if inferredType == "" {
		return ""
	}
	return "artifact" + extensionForArtifactType(inferredType)
}

func artifactsFromAny(value any) []agentArtifact {
	switch typed := value.(type) {
	case []any:
		artifacts := make([]agentArtifact, 0, len(typed))
		for _, item := range typed {
			if artifact, ok := artifactFromAny(item); ok {
				artifacts = append(artifacts, artifact)
			}
		}
		return artifacts
	case map[string]any:
		for _, key := range []string{"files", "artifacts", "artifact_manifest", "reports", "datasets", "images", "outputs", "command_outputs"} {
			if nested, ok := typed[key]; ok {
				if artifacts := artifactsFromAny(nested); len(artifacts) > 0 {
					return artifacts
				}
			}
		}
		if artifact, ok := artifactFromAny(typed); ok {
			return []agentArtifact{artifact}
		}
	}
	return nil
}

func artifactFromAny(value any) (agentArtifact, bool) {
	item, ok := value.(map[string]any)
	if !ok {
		return agentArtifact{}, false
	}
	artifact := agentArtifact{
		ID: stringFromAny(item, "id"),
		Path: nonEmptyString(
			stringFromAny(item, "path"),
			stringFromAny(item, "file_path"),
			stringFromAny(item, "image_path"),
			stringFromAny(item, "filename"),
			stringFromAny(item, "name"),
		),
		Type:    nonEmptyString(stringFromAny(item, "type"), stringFromAny(item, "kind"), stringFromAny(item, "format")),
		Purpose: nonEmptyString(stringFromAny(item, "purpose"), stringFromAny(item, "description"), stringFromAny(item, "summary")),
		Content: nonEmptyString(stringFromAny(item, "content"), stringFromAny(item, "body"), stringFromAny(item, "text"), stringFromAny(item, "html"), stringFromAny(item, "css"), stringFromAny(item, "js"), stringFromAny(item, "javascript"), stringFromAny(item, "typescript"), stringFromAny(item, "code"), stringFromAny(item, "source"), stringFromAny(item, "markdown"), stringFromAny(item, "json"), stringFromAny(item, "csv"), stringFromAny(item, "report"), stringFromAny(item, "dataset"), stringFromAny(item, "command_output"), stringFromAny(item, "stdout"), stringFromAny(item, "output")),
		ContentBase64: nonEmptyString(
			stringFromAny(item, "content_base64"),
			stringFromAny(item, "base64"),
			stringFromAny(item, "data_base64"),
		),
		Encoding: stringFromAny(item, "encoding"),
		Preview:  stringFromAny(item, "preview"),
		HowToRun: stringFromAny(item, "how_to_run"),
		DownloadURL: nonEmptyString(
			stringFromAny(item, "download_url"),
			stringFromAny(item, "url"),
			stringFromAny(item, "href"),
		),
		MIMEType:   nonEmptyString(stringFromAny(item, "mime_type"), stringFromAny(item, "content_type")),
		SizeBytes:  nonZeroInt64(int64FromAny(item, "size_bytes"), int64FromAny(item, "size")),
		Checksum:   nonEmptyString(stringFromAny(item, "checksum_sha256"), stringFromAny(item, "sha256"), stringFromAny(item, "checksum")),
		SourcePath: nonEmptyString(stringFromAny(item, "source_path"), stringFromAny(item, "remote_path")),
	}
	if artifact.ID == "" {
		artifact.ID = artifactIDFromDownloadURL(artifact.DownloadURL)
	}
	if artifact.Type == "" {
		artifact.Type = inferArtifactType(artifact, item)
	}
	if !artifactHasTransferablePayload(artifact) {
		return agentArtifact{}, false
	}
	return artifact, true
}

func artifactIDFromDownloadURL(downloadURL string) string {
	value := strings.TrimSpace(downloadURL)
	if value == "" {
		return ""
	}
	pattern := regexp.MustCompile(`(?i)/api/artifacts/([^/?#]+)/download`)
	match := pattern.FindStringSubmatch(value)
	if len(match) < 2 {
		return ""
	}
	return strings.TrimSpace(match[1])
}

func extractDownloadURLArtifacts(text string, parsed map[string]any) []agentArtifact {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	pattern := regexp.MustCompile(`(?i)(?:https?://[^\s"'()<>\[\]{}]+)?/api/artifacts/([^/?#\s"'()<>\[\]{}]+)/download`)
	matches := pattern.FindAllStringSubmatch(text, -1)
	if len(matches) == 0 {
		return nil
	}
	seen := map[string]bool{}
	artifacts := make([]agentArtifact, 0, len(matches))
	for _, match := range matches {
		if len(match) < 2 {
			continue
		}
		downloadURL := strings.TrimSpace(match[0])
		artifactID := strings.TrimSpace(match[1])
		if downloadURL == "" || seen[downloadURL] {
			continue
		}
		seen[downloadURL] = true
		artifact := agentArtifact{
			ID:          artifactID,
			Path:        inferDownloadedArtifactPath(text, parsed),
			Type:        nonEmptyString(stringFromAny(parsed, "type"), stringFromAny(parsed, "artifact_type"), stringFromAny(parsed, "format")),
			Purpose:     nonEmptyString(stringFromAny(parsed, "purpose"), stringFromAny(parsed, "description"), stringFromAny(parsed, "summary")),
			DownloadURL: downloadURL,
			MIMEType:    nonEmptyString(stringFromAny(parsed, "mime_type"), stringFromAny(parsed, "content_type")),
			SizeBytes:   nonZeroInt64(int64FromAny(parsed, "size_bytes"), int64FromAny(parsed, "size")),
			Checksum:    nonEmptyString(stringFromAny(parsed, "checksum_sha256"), stringFromAny(parsed, "sha256"), checksumFromText(text)),
			SourcePath:  nonEmptyString(stringFromAny(parsed, "source_path"), stringFromAny(parsed, "archive_path"), zipPathFromText(text)),
		}
		if artifact.Type == "" {
			artifact.Type = inferArtifactType(artifact, parsed)
		}
		if artifact.Purpose == "" && strings.HasSuffix(strings.ToLower(artifact.Path), ".zip") {
			artifact.Purpose = "uploaded project archive"
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts
}

func inferDownloadedArtifactPath(text string, parsed map[string]any) string {
	if name := nonEmptyString(
		stringFromAny(parsed, "path"),
		stringFromAny(parsed, "filename"),
		stringFromAny(parsed, "artifact_filename"),
		stringFromAny(parsed, "archive_filename"),
		stringFromAny(parsed, "zip_filename"),
	); name != "" {
		return artifactBasename(name)
	}
	if zipPath := zipPathFromText(text); zipPath != "" {
		return artifactBasename(zipPath)
	}
	if strings.EqualFold(strings.TrimSpace(fmt.Sprintf("%v", parsed["zip_ready"])), "true") ||
		containsAny(strings.ToLower(text), "project.zip", ".zip") {
		return "project.zip"
	}
	return "artifact"
}

func zipPathFromText(text string) string {
	pattern := regexp.MustCompile(`(?i)([A-Za-z]:[^\s"'()<>\[\]{}]+\.zip|/[^\s"'()<>\[\]{}]+\.zip|[A-Za-z0-9_.-]+\.zip)`)
	matches := pattern.FindAllString(text, -1)
	if len(matches) == 0 {
		return ""
	}
	return strings.Trim(matches[len(matches)-1], ".,;:")
}

func artifactBasename(pathValue string) string {
	value := strings.Trim(strings.TrimSpace(pathValue), ".,;:")
	value = strings.ReplaceAll(value, "\\", "/")
	if value == "" {
		return ""
	}
	parts := strings.Split(value, "/")
	return strings.TrimSpace(parts[len(parts)-1])
}

func checksumFromText(text string) string {
	pattern := regexp.MustCompile(`(?i)\bsha256\b\s*[:=]\s*([a-f0-9]{64})`)
	match := pattern.FindStringSubmatch(text)
	if len(match) < 2 {
		return ""
	}
	return strings.ToLower(match[1])
}

func artifactHasTransferablePayload(artifact agentArtifact) bool {
	return strings.TrimSpace(artifact.ID) != "" ||
		strings.TrimSpace(artifact.Path) != "" ||
		strings.TrimSpace(artifact.Content) != "" ||
		strings.TrimSpace(artifact.ContentBase64) != "" ||
		strings.TrimSpace(artifact.DownloadURL) != "" ||
		strings.TrimSpace(artifact.SourcePath) != ""
}

func extractFencedCodeArtifacts(text string) []agentArtifact {
	text = strings.TrimSpace(text)
	if text == "" {
		return nil
	}
	fencePattern := regexp.MustCompile("(?s)```([A-Za-z0-9_+.-]*)\\s*\\n(.*?)\\n```")
	matches := fencePattern.FindAllStringSubmatchIndex(text, -1)
	if len(matches) == 0 {
		return nil
	}
	artifacts := make([]agentArtifact, 0, len(matches))
	for index, match := range matches {
		if len(match) < 6 || match[4] < 0 || match[5] < 0 {
			continue
		}
		language := strings.ToLower(strings.TrimSpace(text[match[2]:match[3]]))
		content := strings.TrimSpace(text[match[4]:match[5]])
		if content == "" {
			continue
		}
		artifactType := normalizeFenceArtifactType(language, content)
		if artifactType == "" && !looksLikeCodeDeliverable(content) {
			continue
		}
		path := filenameNearFence(text[:match[0]], artifactType, index+1)
		artifact := agentArtifact{
			Path:    path,
			Type:    nonEmptyString(artifactType, "text"),
			Content: content,
			Purpose: "file content returned in fenced code block",
		}
		if artifact.Path == "" {
			artifact.Path = fmt.Sprintf("artifact_%d%s", index+1, extensionForArtifactType(artifact.Type))
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts
}

func normalizeFenceArtifactType(language string, content string) string {
	switch strings.ToLower(strings.TrimSpace(language)) {
	case "html", "htm":
		return "html"
	case "css":
		return "css"
	case "js", "javascript", "mjs", "cjs":
		return "javascript"
	case "ts", "typescript":
		return "typescript"
	case "json":
		return "json"
	case "csv":
		return "csv"
	case "md", "markdown":
		return "markdown"
	case "txt", "text":
		return "text"
	}
	lower := strings.ToLower(strings.TrimSpace(content))
	switch {
	case strings.Contains(lower, "<!doctype html") || strings.Contains(lower, "<html"):
		return "html"
	case strings.HasPrefix(lower, "{") || strings.HasPrefix(lower, "["):
		return "json"
	default:
		return ""
	}
}

func filenameNearFence(prefix string, artifactType string, index int) string {
	const maxLookback = 240
	runes := []rune(prefix)
	if len(runes) > maxLookback {
		prefix = string(runes[len(runes)-maxLookback:])
	}
	lines := strings.Split(prefix, "\n")
	filenamePattern := regexp.MustCompile(`([A-Za-z0-9._/-]+\.(html|htm|css|js|mjs|cjs|ts|json|csv|md|markdown|txt))`)
	for i := len(lines) - 1; i >= 0; i-- {
		line := strings.TrimSpace(lines[i])
		line = strings.Trim(line, "`*_#:- ")
		if line == "" {
			continue
		}
		match := filenamePattern.FindString(line)
		if match != "" {
			return match
		}
	}
	return fmt.Sprintf("artifact_%d%s", index, extensionForArtifactType(artifactType))
}

func extensionForArtifactType(artifactType string) string {
	switch strings.ToLower(strings.TrimSpace(artifactType)) {
	case "html":
		return ".html"
	case "css":
		return ".css"
	case "javascript":
		return ".js"
	case "typescript":
		return ".ts"
	case "json":
		return ".json"
	case "csv":
		return ".csv"
	case "markdown":
		return ".md"
	case "text":
		return ".txt"
	default:
		return ".txt"
	}
}

func nonZeroInt64(values ...int64) int64 {
	for _, value := range values {
		if value != 0 {
			return value
		}
	}
	return 0
}

func inferArtifactType(artifact agentArtifact, raw map[string]any) string {
	for _, key := range []string{"html", "css", "js", "javascript", "typescript", "code", "source", "markdown", "json", "csv", "report", "dataset", "command_output", "stdout", "output", "image_path"} {
		if strings.TrimSpace(stringFromAny(raw, key)) == "" {
			continue
		}
		switch key {
		case "js", "javascript":
			return "javascript"
		case "typescript":
			return "typescript"
		case "source":
			return "code"
		case "stdout", "output", "command_output":
			return "command_output"
		case "image_path":
			return "image"
		default:
			return key
		}
	}
	path := strings.ToLower(strings.TrimSpace(artifact.Path))
	switch {
	case strings.HasSuffix(path, ".html"):
		return "html"
	case strings.HasSuffix(path, ".css"):
		return "css"
	case strings.HasSuffix(path, ".js"), strings.HasSuffix(path, ".ts"):
		return "code"
	case strings.HasSuffix(path, ".md"):
		return "markdown"
	case strings.HasSuffix(path, ".json"):
		return "json"
	case strings.HasSuffix(path, ".csv"):
		return "csv"
	case strings.HasSuffix(path, ".zip"):
		return "zip"
	case strings.HasSuffix(path, ".tar"), strings.HasSuffix(path, ".tgz"), strings.HasSuffix(path, ".tar.gz"):
		return "archive"
	case strings.HasSuffix(path, ".png"), strings.HasSuffix(path, ".jpg"), strings.HasSuffix(path, ".jpeg"), strings.HasSuffix(path, ".gif"), strings.HasSuffix(path, ".webp"):
		return "image"
	default:
		return normalizeFenceArtifactType("", artifact.Content)
	}
}

func detectStructuredRecords(parsed map[string]any) (kind string, count int, samples []string) {
	key, items := firstStructuredRecordArray(parsed)
	if key == "" || len(items) == 0 {
		return "", 0, nil
	}
	limit := len(items)
	if limit > 8 {
		limit = 8
	}
	for i := 0; i < limit; i++ {
		if item, ok := items[i].(map[string]any); ok {
			samples = append(samples, sampleRecordLine(i+1, item))
		}
	}
	return key, len(items), samples
}

func sampleRecordLine(index int, item map[string]any) string {
	name := nonEmptyString(stringFromAny(item, "name"), stringFromAny(item, "title"), stringFromAny(item, "id"), "unknown")
	field := nonEmptyString(stringFromAny(item, "field"), stringFromAny(item, "category"), stringFromAny(item, "type"))
	sourceURL := nonEmptyString(stringFromAny(item, "source_url"), stringFromAny(item, "url"))
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("%d. %s", index, name))
	if field != "" {
		builder.WriteString(" - ")
		builder.WriteString(field)
	}
	if sourceURL != "" {
		builder.WriteString(" (")
		builder.WriteString(sourceURL)
		builder.WriteString(")")
	}
	return builder.String()
}

func taskSignature(agent entity.Agent, task orchestrationTask, dependencyContexts ...[]blackboardEntry) string {
	dependsOn := append([]string{}, task.DependsOn...)
	sort.Strings(dependsOn)
	requiredCapabilities := append([]string{}, task.RequiredCapabilities...)
	sort.Strings(requiredCapabilities)
	var dependencyContext any
	if len(dependencyContexts) > 0 {
		dependencyContext = dependencySignatureContext(dependencyContexts[0], task)
	}

	payload := map[string]any{
		"agent_id":              strings.TrimSpace(agent.ID),
		"agent_name":            strings.ToLower(strings.TrimSpace(agent.Name)),
		"agent_role":            strings.ToLower(strings.TrimSpace(agent.Role)),
		"task_id":               strings.TrimSpace(task.ID),
		"purpose":               strings.TrimSpace(task.Purpose),
		"prompt":                strings.TrimSpace(task.Prompt),
		"depends_on":            dependsOn,
		"required_capabilities": requiredCapabilities,
		"dependency_context":    dependencyContext,
	}
	data, _ := json.Marshal(payload)
	sum := sha256.Sum256(data)
	return fmt.Sprintf("sha256:%x", sum[:])
}

func dependencySignatureContext(entries []blackboardEntry, task orchestrationTask) []map[string]any {
	if len(task.DependsOn) == 0 || len(entries) == 0 {
		return nil
	}
	depSet := map[string]bool{}
	for _, dependency := range task.DependsOn {
		dependency = sanitizeTaskID(dependency, 0)
		if dependency != "" {
			depSet[dependency] = true
		}
	}
	if len(depSet) == 0 {
		return nil
	}
	context := make([]map[string]any, 0, len(depSet))
	for _, entry := range entries {
		entryTaskID := sanitizeTaskID(entry.Metadata["task_id"], 0)
		entryKey := sanitizeTaskID(entry.Key, 0)
		entryLabel := sanitizeTaskID(entry.Label, 0)
		if !depSet[entryTaskID] && !depSet[entryKey] && !depSet[entryLabel] {
			continue
		}
		sum := sha256.Sum256([]byte(entry.Content))
		context = append(context, map[string]any{
			"task_id":      nonEmptyString(entryTaskID, entryKey, entryLabel),
			"status":       strings.ToLower(strings.TrimSpace(entry.Status)),
			"content_hash": fmt.Sprintf("sha256:%x", sum[:]),
			"content_len":  len([]rune(entry.Content)),
		})
	}
	sort.Slice(context, func(i, j int) bool {
		left, _ := context[i]["task_id"].(string)
		right, _ := context[j]["task_id"].(string)
		return left < right
	})
	return context
}

func taskMetadata(agent entity.Agent, task orchestrationTask, dependencyContexts ...[]blackboardEntry) map[string]string {
	return map[string]string{
		"agent_id":       agent.ID,
		"task_id":        task.ID,
		"task_signature": taskSignature(agent, task, dependencyContexts...),
	}
}

func findCachedBlackboardResult(entries []blackboardEntry, agent entity.Agent, task orchestrationTask) *blackboardEntry {
	signature := taskSignature(agent, task, entries)
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		status := normalizeReusableStatus(entry.Status)
		if status == "" {
			continue
		}
		if strings.TrimSpace(entry.Content) == "" || providerFailureFromOutput(entry.Content) != nil {
			continue
		}
		if !sameAgentForCache(entry, agent) {
			continue
		}
		cachedSignature := strings.TrimSpace(entry.Metadata["task_signature"])
		if cachedSignature == "" || cachedSignature != signature {
			continue
		}
		if !sameTaskForCache(entry, task) {
			continue
		}
		copied := entry
		return &copied
	}
	return nil
}

func normalizeReusableStatus(status string) string {
	switch strings.ToLower(strings.TrimSpace(status)) {
	case "done", "completed", "success", "ok":
		return "done"
	case "partial", "warning":
		return "partial"
	default:
		return ""
	}
}

func sameAgentForCache(entry blackboardEntry, agent entity.Agent) bool {
	entryAgent := strings.ToLower(strings.TrimSpace(entry.AgentName))
	entryRole := strings.ToLower(strings.TrimSpace(entry.Role))
	agentName := strings.ToLower(strings.TrimSpace(agent.Name))
	agentRole := strings.ToLower(strings.TrimSpace(agent.Role))
	if agentName != "" && entryAgent == agentName {
		return true
	}
	if agentRole != "" && entryRole == agentRole {
		return true
	}
	return false
}

func sameTaskForCache(entry blackboardEntry, task orchestrationTask) bool {
	entryLabel := strings.ToLower(strings.TrimSpace(entry.Label))
	entryKey := strings.ToLower(strings.TrimSpace(entry.Key))
	purpose := strings.ToLower(strings.TrimSpace(task.Purpose))
	taskID := strings.ToLower(strings.TrimSpace(task.ID))
	if purpose != "" && entryLabel == purpose {
		return true
	}
	if taskID != "" && (strings.Contains(entryKey, taskID) || entryLabel == taskID) {
		return true
	}
	if purpose != "" && taskID == "" && strings.Contains(entryKey, sanitizeTaskID(purpose, 0)) {
		return true
	}
	return false
}

func formatSpecialistResultsForSynthesis(results []specialistResult) string {
	var builder strings.Builder
	for _, result := range results {
		builder.WriteString("## ")
		builder.WriteString(nonEmptyString(result.AgentName, result.Role, result.AgentID, "Agent"))
		if result.Role != "" {
			builder.WriteString(" (")
			builder.WriteString(result.Role)
			builder.WriteString(")")
		}
		builder.WriteString("\n")
		builder.WriteString("Status: ")
		builder.WriteString(nonEmptyString(result.Status, "unknown"))
		builder.WriteString("\n")
		if result.CallID != "" {
			builder.WriteString("Call ID: ")
			builder.WriteString(result.CallID)
			builder.WriteString("\n")
		}
		if result.Purpose != "" {
			builder.WriteString("Purpose: ")
			builder.WriteString(result.Purpose)
			builder.WriteString("\n")
		}
		if result.Score > 0 {
			builder.WriteString("Score: ")
			builder.WriteString(fmt.Sprintf("%.2f", result.Score))
			if result.Evaluation != "" {
				builder.WriteString(" - ")
				builder.WriteString(result.Evaluation)
			}
			builder.WriteString("\n")
		}
		builder.WriteString("Result summary:\n")
		builder.WriteString(summarizeResultContent(result, 4500))
		builder.WriteString("\n\n")
	}
	return strings.TrimSpace(builder.String())
}

func formatBlackboardSummary(entries []blackboardEntry) string {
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
		builder.WriteString(nonEmptyString(entry.AgentName, entry.Key, "workspace"))
		if entry.Label != "" {
			builder.WriteString(" / ")
			builder.WriteString(entry.Label)
		}
		if entry.Status != "" {
			builder.WriteString(" [")
			builder.WriteString(entry.Status)
			builder.WriteString("]")
		}
		builder.WriteString(": ")
		builder.WriteString(truncateRunes(summarizeEntryContent(entry.Content), 900))
		builder.WriteString("\n")
	}
	return strings.TrimSpace(truncateRunes(builder.String(), 7000))
}

func summarizeEntryContent(content string) string {
	if summary, ok := summarizeStructuredContent(content); ok {
		return summary
	}
	return strings.TrimSpace(content)
}

func summarizeResultContent(result specialistResult, maxRunes int) string {
	content := strings.TrimSpace(result.Content)
	if content == "" {
		return "No result content."
	}
	if summary, ok := summarizeStructuredContent(content); ok {
		return summary
	}
	if maxRunes <= 0 {
		maxRunes = 3000
	}
	return truncateRunes(content, maxRunes)
}

func summarizeStructuredContent(content string) (string, bool) {
	normalized := normalizeAgentOutput(content)
	if !normalized.Structured {
		return "", false
	}
	var builder strings.Builder
	if normalized.Status != "" && normalized.Status != "done" {
		builder.WriteString("Status: ")
		builder.WriteString(normalized.Status)
		builder.WriteString("\n")
	}
	if normalized.Summary != "" {
		builder.WriteString("Summary: ")
		builder.WriteString(normalized.Summary)
		builder.WriteString("\n")
	}
	if normalized.ArtifactStrategy != "" {
		builder.WriteString("Artifact strategy: ")
		builder.WriteString(normalized.ArtifactStrategy)
		builder.WriteString("\n")
	}
	if transferInfo := formatStructuredArtifactTransferInfo(content); transferInfo != "" {
		builder.WriteString(transferInfo)
		builder.WriteString("\n")
	}
	if len(normalized.Artifacts) > 0 {
		builder.WriteString("Artifact files:\n")
		for _, file := range normalized.Artifacts {
			builder.WriteString("- ")
			builder.WriteString(nonEmptyString(file.Path, "inline artifact"))
			if file.Type != "" {
				builder.WriteString(" [")
				builder.WriteString(file.Type)
				builder.WriteString("]")
			}
			if file.Purpose != "" {
				builder.WriteString(": ")
				builder.WriteString(file.Purpose)
			}
			if file.Content != "" {
				builder.WriteString(" (content included)")
			} else if file.Preview != "" {
				builder.WriteString(" (preview included)")
			}
			builder.WriteString("\n")
		}
		if howToRun := firstArtifactRunCommand(normalized.Artifacts); howToRun != "" {
			builder.WriteString("How to run: ")
			builder.WriteString(howToRun)
			builder.WriteString("\n")
		}
	}
	if normalized.DataRecords > 0 {
		builder.WriteString(fmt.Sprintf("Research dataset: %d %s record(s).\n", normalized.DataRecords, nonEmptyString(normalized.DataKind, "data")))
		if len(normalized.DataSamples) > 0 {
			builder.WriteString("Sample records:\n")
		}
		for _, sample := range normalized.DataSamples {
			builder.WriteString("- ")
			builder.WriteString(sample)
			builder.WriteString("\n")
		}
		builder.WriteString("Full structured dataset is available in the timeline/workspace detail.")
	}
	if len(normalized.Warnings) > 0 {
		builder.WriteString("\nWarnings:\n- ")
		builder.WriteString(strings.Join(normalized.Warnings, "\n- "))
	}
	if len(normalized.Errors) > 0 {
		builder.WriteString("\nErrors:\n- ")
		builder.WriteString(strings.Join(normalized.Errors, "\n- "))
	}
	if len(normalized.NextSteps) > 0 {
		builder.WriteString("\nNext steps:\n- ")
		builder.WriteString(strings.Join(normalized.NextSteps, "\n- "))
	}
	return strings.TrimSpace(builder.String()), true
}

func formatStructuredArtifactTransferInfo(content string) string {
	var parsed map[string]any
	source := strings.TrimSpace(content)
	if err := json.Unmarshal([]byte(source), &parsed); err != nil {
		if err := json.Unmarshal([]byte(extractJSONObject(source)), &parsed); err != nil {
			return ""
		}
	}
	var builder strings.Builder
	if project := nonEmptyString(stringFromAny(parsed, "project_name"), stringFromAny(parsed, "name")); project != "" {
		builder.WriteString("Project: ")
		builder.WriteString(project)
		builder.WriteString("\n")
	}
	if zipMap, ok := parsed["zip"].(map[string]any); ok {
		if filename := nonEmptyString(stringFromAny(zipMap, "filename"), stringFromAny(zipMap, "path")); filename != "" {
			builder.WriteString("Archive: ")
			builder.WriteString(filename)
			if sha := stringFromAny(zipMap, "sha256"); sha != "" {
				builder.WriteString(" (sha256: ")
				builder.WriteString(sha)
				builder.WriteString(")")
			}
			builder.WriteString("\n")
		}
	}
	if tree := stringSliceFromAny(parsed["tree_overview"]); len(tree) > 0 {
		limit := len(tree)
		if limit > 12 {
			limit = 12
		}
		builder.WriteString("Project files:\n")
		for _, item := range tree[:limit] {
			builder.WriteString("- ")
			builder.WriteString(item)
			builder.WriteString("\n")
		}
		if limit < len(tree) {
			builder.WriteString(fmt.Sprintf("- ... %d more\n", len(tree)-limit))
		}
	}
	if uploadMap, ok := parsed["upload"].(map[string]any); ok {
		if request := stringFromAny(uploadMap, "request"); request != "" {
			builder.WriteString("Upload command: ")
			builder.WriteString(request)
			builder.WriteString("\n")
		}
		if status := int64FromAny(uploadMap, "http_status"); status != 0 {
			builder.WriteString("Upload HTTP status: ")
			builder.WriteString(strconv.FormatInt(status, 10))
			builder.WriteString("\n")
		}
		if errText := nonEmptyString(stringFromAny(uploadMap, "error"), stringFromAny(uploadMap, "raw_response")); errText != "" {
			builder.WriteString("Upload response: ")
			builder.WriteString(truncateRunes(errText, 500))
			builder.WriteString("\n")
		}
	}
	if downloadURL := stringFromAny(parsed, "download_url"); downloadURL != "" {
		builder.WriteString("Download URL: ")
		builder.WriteString(downloadURL)
		builder.WriteString("\n")
	}
	return strings.TrimSpace(builder.String())
}

func firstArtifactRunCommand(artifacts []agentArtifact) string {
	for _, artifact := range artifacts {
		if strings.TrimSpace(artifact.HowToRun) != "" {
			return strings.TrimSpace(artifact.HowToRun)
		}
	}
	return ""
}

func appendRequestedArtifactContents(answer string, userRequest string, results []specialistResult) string {
	answer = strings.TrimSpace(answer)
	artifactContents := formatRequestedArtifactContents(userRequest, results)
	if artifactContents == "" {
		return answer
	}
	if answerContainsArtifactContent(answer, results) {
		return answer
	}
	if answer == "" {
		return artifactContents
	}
	return answer + "\n\n" + artifactContents
}

func appendIntentAwareDelivery(answer string, userRequest string, results []specialistResult) string {
	answer = strings.TrimSpace(answer)
	appendix := formatIntentDeliveryAppendix(userRequest, results)
	if appendix == "" {
		return answer
	}
	if answerContainsDelivery(answer, appendix, results) {
		return answer
	}
	if answer == "" {
		return appendix
	}
	return answer + "\n\n" + appendix
}

func formatIntentDeliveryAppendix(userRequest string, results []specialistResult) string {
	intent := detectDeliveryIntent(userRequest)
	var sections []string
	if intent.Artifact {
		if artifacts := formatRequestedArtifactContents(userRequest, results); artifacts != "" {
			return artifacts
		}
	}
	if intent.Data {
		if data := formatRequestedDataContents(userRequest, results); data != "" {
			sections = append(sections, data)
		}
	}
	if intent.Review {
		if review := formatRoleDeliverySection("Review / QA result", results, "review", "reviewer", "qa", "critic", "critique", "audit", "verify", "validate"); review != "" {
			sections = append(sections, review)
		}
	}
	if intent.Debug {
		if debug := formatRoleDeliverySection("Debug / root-cause result", results, "debug", "bug", "error", "fix", "issue", "problem", "root cause"); debug != "" {
			sections = append(sections, debug)
		}
	}
	if intent.Analysis {
		if analysis := formatRoleDeliverySection("Analysis result", results, "analysis", "analyze", "analyst", "summary", "explain", "compare", "recommend"); analysis != "" {
			sections = append(sections, analysis)
		}
	}
	if len(sections) == 0 {
		return ""
	}
	return strings.TrimSpace(strings.Join(sections, "\n\n"))
}

func deterministicDeliveryFinalAnswer(userRequest string, results []specialistResult) string {
	if !shouldFinishWithDeterministicDelivery(userRequest, results) && !shouldStopAfterArtifactUploadFailure(userRequest, results) {
		return ""
	}
	scored := cloneSpecialistResults(results)
	applyScoresToResults(scored, heuristicScores(scored))
	return fallbackFinalAnswer(userRequest, scored, nil)
}

func shouldFinishWithDeterministicDelivery(userRequest string, results []specialistResult) bool {
	if shouldFinishWithArtifactResults(userRequest, results) {
		return true
	}
	if strings.TrimSpace(formatIntentDeliveryAppendix(userRequest, results)) == "" {
		return false
	}
	intent := detectDeliveryIntent(userRequest)
	return intent.Data || intent.Review || intent.Debug || intent.Analysis
}

func shouldFinishWithArtifactResults(userRequest string, results []specialistResult) bool {
	if !userLikelyWantsArtifactContent(userRequest) {
		return false
	}
	for _, result := range results {
		status := strings.ToLower(strings.TrimSpace(result.Status))
		if status != "" && status != "done" && status != "partial" && status != "warning" {
			continue
		}
		if providerFailureFromOutput(result.Content) != nil {
			continue
		}
		normalized := normalizeAgentOutput(result.Content)
		for _, artifact := range normalized.Artifacts {
			if artifactContentLooksLikeFailure(artifact) {
				continue
			}
			if artifactHasDownload(artifact) {
				return true
			}
			if strings.TrimSpace(artifactInlineTextContent(artifact)) != "" && artifactShouldBeShownInChat(userRequest, artifact) {
				return true
			}
		}
	}
	return false
}

func shouldStopAfterArtifactUploadFailure(userRequest string, results []specialistResult) bool {
	if !requestLikelyNeedsArtifactUpload(userRequest) {
		return false
	}
	hasUploadSuccess := false
	hasUploadAttempt := false
	hasUploadFailure := false
	for _, result := range results {
		if providerFailureFromOutput(result.Content) != nil {
			continue
		}
		normalized := normalizeAgentOutput(result.Content)
		if outputHasUploadedArchive(normalized) {
			hasUploadSuccess = true
			continue
		}
		if resultShowsArtifactUploadAttempt(result.Content, normalized) {
			hasUploadAttempt = true
		}
		if resultShowsArtifactUploadFailure(result.Content, normalized) {
			hasUploadFailure = true
		}
	}
	return hasUploadAttempt && hasUploadFailure && !hasUploadSuccess
}

func requestLikelyNeedsArtifactUpload(userRequest string) bool {
	value := strings.ToLower(strings.TrimSpace(userRequest))
	return containsAny(value,
		"/api/artifacts", "download_url", "upload", "artifact store", "artifact bus",
		"zip", ".zip", "project", "repo", "repository", "folder", "directory", "archive",
		"binary", "docx", "pdf", "png", "jpg", "jpeg", "webp", "gif",
	)
}

func resultShowsArtifactUploadAttempt(content string, output normalizedAgentOutput) bool {
	lower := strings.ToLower(strings.TrimSpace(content))
	if resultRequestsArtifactUploadApproval(content) {
		return true
	}
	if containsAny(lower, "/api/artifacts", "download_url", "upload", "curl ", "multipart/form-data") &&
		containsAny(lower, "zip", ".zip", "artifact", "file", "project", "source_path") {
		return true
	}
	if strings.TrimSpace(output.ArtifactStrategy) == "zip_upload" || strings.TrimSpace(output.ArtifactStrategy) == "binary_upload" {
		return true
	}
	for _, artifact := range output.Artifacts {
		value := strings.ToLower(strings.TrimSpace(artifact.Type + " " + artifact.MIMEType + " " + artifact.Path + " " + artifact.SourcePath + " " + artifact.DownloadURL))
		if containsAny(value, "zip", ".zip", "archive", "docx", "pdf", "png", "jpg", "jpeg", "webp", "gif") {
			return true
		}
	}
	return false
}

func resultShowsArtifactUploadFailure(content string, output normalizedAgentOutput) bool {
	lower := strings.ToLower(strings.TrimSpace(content))
	if resultRequestsArtifactUploadApproval(content) {
		return true
	}
	if len(output.Errors) > 0 {
		return true
	}
	httpStatusFailure := regexp.MustCompile(`(?i)"?http_status"?\s*:\s*"?[45][0-9][0-9]"?`).MatchString(content)
	if httpStatusFailure {
		return true
	}
	if containsAny(lower,
		"upload failed", "failed to upload", "curl:", "couldn't connect", "could not connect", "failed to connect",
		"connection refused", "connection timed out", "timeout", "404: not found", "not found", "unauthorized",
		"forbidden", "empty response",
	) && containsAny(lower, "upload", "/api/artifacts", "download_url", "project.zip", ".zip", "artifact") {
		return true
	}
	if containsAny(lower, `"download_url":""`, `"download_url": ""`, `"download_url":null`, `"download_url": null`) &&
		containsAny(lower, "upload", "http_status", "project.zip", ".zip", "/api/artifacts") {
		return true
	}
	return false
}

func resultRequestsArtifactUploadApproval(content string) bool {
	lower := strings.ToLower(strings.TrimSpace(content))
	if lower == "" {
		return false
	}
	approval := containsAny(lower,
		"permission", "approval", "approve", "confirm", "authorization", "allow me",
		"ขออนุญาต", "ยืนยัน", "อนุญาต", "บล็อก", "ถูกบล็อก", "ไม่เข้ารหัส", "ระบบเลยบล็อก",
	)
	upload := containsAny(lower,
		"/api/artifacts", "download_url", "upload", "artifact", "อัปโหลด", "ส่งไฟล์", "ไฟล์ไปที่",
	)
	deleteGate := containsAny(lower,
		"delete", "remove", "rm -", "unlink", "cleanup", "clean up",
		"ลบไฟล์", "ลบโฟลเดอร์", "ลบไฟล์/โฟลเดอร์", "ลบ", "ไฟล์ส่วนเกิน", "โฟลเดอร์",
	) && containsAny(lower,
		"project", "root", "path", "directory", "folder", "backend", "frontend", "ไฟล์", "โฟลเดอร์", "พาธ",
	)
	return approval && (upload || deleteGate)
}

func cloneSpecialistResults(results []specialistResult) []specialistResult {
	cloned := make([]specialistResult, len(results))
	copy(cloned, results)
	return cloned
}

func emitAssistantTextDeltas(emit OrchestrationEmitter, text string) {
	if emit == nil {
		return
	}
	runes := []rune(text)
	if len(runes) == 0 {
		return
	}
	const chunkSize = 512
	for start := 0; start < len(runes); start += chunkSize {
		end := start + chunkSize
		if end > len(runes) {
			end = len(runes)
		}
		_ = emit("response.output_text.delta", map[string]string{"delta": string(runes[start:end])})
	}
}

func emitAssistantCompleted(emit OrchestrationEmitter) {
	if emit == nil {
		return
	}
	_ = emit("response.completed", map[string]any{
		"response": map[string]any{
			"usage": map[string]int{
				"input_tokens":  0,
				"output_tokens": 0,
				"total_tokens":  0,
			},
		},
	})
}

func detectDeliveryIntent(userRequest string) deliveryIntent {
	value := strings.ToLower(strings.TrimSpace(userRequest))
	intent := deliveryIntent{
		Artifact: userLikelyWantsArtifactContent(userRequest),
		Data: containsAny(value,
			"research", "data", "dataset", "records", "items", "list", "top ", "rank", "collect", "extract", "find",
			"หาข้อมูล", "รวบรวม", "ข้อมูล", "รายชื่อ", "รายการ", "อันดับ", "ค้นหา",
		),
		Review: containsAny(value,
			"review", "qa", "critic", "critique", "audit", "verify", "validate", "check",
			"รีวิว", "ตรวจ", "ตรวจสอบ", "วิจารณ์",
		),
		Debug: containsAny(value,
			"debug", "bug", "error", "fix", "issue", "problem", "root cause", "why", "failed", "failure",
			"บัค", "เออเรอร์", "แก้", "ปัญหา", "ทำไม", "พัง", "ไม่ทำงาน",
		),
		Analysis: containsAny(value,
			"analyze", "analysis", "explain", "summary", "summarize", "compare", "recommend", "risk", "plan",
			"วิเคราะห์", "อธิบาย", "สรุป", "เปรียบเทียบ", "แนะนำ", "ความเสี่ยง", "แผน",
		),
	}
	if intent.Debug && requestLooksLikeSecurityNewsReport(value) && !requestLooksLikeTroubleshooting(value) {
		intent.Debug = false
	}
	return intent
}

func requestLooksLikeSecurityNewsReport(value string) bool {
	return containsAny(value,
		"security news", "vulnerability", "vulnerabilities", "cve", "security advisory", "data breach", "ransomware", "malware",
		"ข่าว", "ช่องโหว่", "ความปลอดภัย", "รายงานช่องโหว่",
	)
}

func requestLooksLikeTroubleshooting(value string) bool {
	return containsAny(value,
		"debug", "root cause", "stack trace", "traceback", "error log", "failed", "failure", "why failed",
		"บัค", "ดีบัก", "ทำไม", "พัง", "ไม่ทำงาน", "หาสาเหตุ",
	)
}

func formatRequestedArtifactContents(userRequest string, results []specialistResult) string {
	if !userLikelyWantsArtifactContent(userRequest) {
		return ""
	}
	var builder strings.Builder
	var downloadable strings.Builder
	for _, result := range results {
		normalized := normalizeAgentOutput(result.Content)
		for _, artifact := range normalized.Artifacts {
			if artifactHasDownload(artifact) {
				if downloadable.Len() == 0 {
					downloadable.WriteString("Generated files:\n\n")
				}
				name := nonEmptyString(artifact.Path, artifact.Purpose, artifact.ID, "artifact")
				downloadable.WriteString("- ")
				downloadable.WriteString(name)
				if artifact.Type != "" {
					downloadable.WriteString(" [")
					downloadable.WriteString(artifact.Type)
					downloadable.WriteString("]")
				}
				if artifact.ID != "" {
					downloadable.WriteString(": /api/artifacts/")
					downloadable.WriteString(artifact.ID)
					downloadable.WriteString("/download")
				} else if artifact.DownloadURL != "" {
					downloadable.WriteString(": ")
					downloadable.WriteString(artifact.DownloadURL)
				}
				if artifact.Purpose != "" {
					downloadable.WriteString(" - ")
					downloadable.WriteString(artifact.Purpose)
				}
				downloadable.WriteString("\n")
			}
			content := strings.TrimSpace(artifactInlineTextContent(artifact))
			if content == "" || !artifactShouldBeShownInChat(userRequest, artifact) {
				continue
			}
			if builder.Len() == 0 {
				builder.WriteString("Generated file contents:\n\n")
			}
			name := nonEmptyString(artifact.Path, artifact.Purpose, "inline artifact")
			builder.WriteString("### ")
			builder.WriteString(name)
			if artifact.Type != "" {
				builder.WriteString(" [")
				builder.WriteString(artifact.Type)
				builder.WriteString("]")
			}
			builder.WriteString("\n\n")
			language := codeFenceLanguage(artifact)
			builder.WriteString("```")
			builder.WriteString(language)
			builder.WriteString("\n")
			displayContent, truncated := truncateRunesWithFlag(content, chatArtifactContentLimit)
			builder.WriteString(displayContent)
			builder.WriteString("\n```\n")
			if truncated {
				builder.WriteString("\nContent is longer than the chat display limit; full content is available in the timeline/workspace artifact detail.\n")
			}
			builder.WriteString("\n")
		}
	}
	if downloadable.Len() > 0 {
		if builder.Len() > 0 {
			builder.WriteString("\n")
		}
		builder.WriteString(strings.TrimSpace(downloadable.String()))
	}
	return strings.TrimSpace(builder.String())
}

func (uc *ChatUseCase) appendStoredArtifactContents(answer string, conversationID string, userRequest string, results []specialistResult) string {
	answer = strings.TrimSpace(answer)
	if uc == nil || uc.artifactUseCase == nil || !userLikelyWantsArtifactContent(userRequest) {
		return answer
	}
	if answerContainsArtifactContent(answer, results) {
		return answer
	}
	section := uc.formatStoredArtifactContentsForChat(conversationID, userRequest, results, answer)
	if section == "" {
		return answer
	}
	if answer == "" {
		return section
	}
	return answer + "\n\n" + section
}

func (uc *ChatUseCase) formatStoredArtifactContentsForChat(conversationID string, userRequest string, results []specialistResult, existingAnswer string) string {
	if strings.TrimSpace(conversationID) == "" {
		return ""
	}
	artifacts, err := uc.artifactUseCase.GetArtifactsByConversation(conversationID)
	if err != nil || len(artifacts) == 0 {
		return ""
	}
	resultCallIDs, resultArtifactIDs, resultArtifactNames := resultArtifactRefs(results)
	var builder strings.Builder
	for _, stored := range artifacts {
		if !storedArtifactBelongsToResults(stored, resultCallIDs, resultArtifactIDs, resultArtifactNames) {
			continue
		}
		probeArtifact := agentArtifact{
			ID:       stored.ID,
			Path:     stored.Filename,
			Type:     stored.ArtifactType,
			MIMEType: stored.MIMEType,
			Content:  "x",
		}
		if !artifactShouldBeShownInChat(userRequest, probeArtifact) {
			continue
		}
		content, truncated, ok := uc.readStoredArtifactForChat(stored)
		if !ok {
			continue
		}
		probe := content
		if len([]rune(probe)) > 120 {
			probe = string([]rune(probe)[:120])
		}
		if probe != "" && strings.Contains(existingAnswer, probe) {
			continue
		}
		if builder.Len() == 0 {
			builder.WriteString("Generated file contents:\n\n")
		}
		name := nonEmptyString(stored.Filename, stored.SourcePath, stored.ID, "artifact")
		builder.WriteString("### ")
		builder.WriteString(name)
		if stored.ArtifactType != "" {
			builder.WriteString(" [")
			builder.WriteString(stored.ArtifactType)
			builder.WriteString("]")
		}
		builder.WriteString("\n\n")
		language := codeFenceLanguage(probeArtifact)
		builder.WriteString("```")
		builder.WriteString(language)
		builder.WriteString("\n")
		builder.WriteString(content)
		builder.WriteString("\n```\n")
		if truncated {
			builder.WriteString("\nContent is longer than the chat display limit; full content is available in Files.\n")
		}
		builder.WriteString("\n")
	}
	return strings.TrimSpace(builder.String())
}

func (uc *ChatUseCase) readStoredArtifactForChat(stored entity.Artifact) (string, bool, bool) {
	if uc == nil || uc.artifactUseCase == nil || strings.TrimSpace(stored.ID) == "" {
		return "", false, false
	}
	_, reader, err := uc.artifactUseCase.OpenArtifact(stored.ID)
	if err != nil {
		return "", false, false
	}
	defer reader.Close()
	const maxBytes = chatArtifactContentLimit*4 + 1
	data, err := io.ReadAll(io.LimitReader(reader, maxBytes))
	if err != nil || len(data) == 0 {
		return "", false, false
	}
	content := strings.TrimSpace(string(data))
	if content == "" {
		return "", false, false
	}
	display, runeTruncated := truncateRunesWithFlag(content, chatArtifactContentLimit)
	byteTruncated := int64(len(data)) < stored.SizeBytes || len(data) >= maxBytes
	return display, runeTruncated || byteTruncated, true
}

func resultArtifactRefs(results []specialistResult) (map[string]bool, map[string]bool, map[string]bool) {
	callIDs := map[string]bool{}
	artifactIDs := map[string]bool{}
	artifactNames := map[string]bool{}
	for _, result := range results {
		if strings.TrimSpace(result.CallID) != "" {
			callIDs[result.CallID] = true
		}
		normalized := normalizeAgentOutput(result.Content)
		for _, artifact := range normalized.Artifacts {
			if strings.TrimSpace(artifact.ID) != "" {
				artifactIDs[artifact.ID] = true
			}
			for _, name := range []string{artifact.Path, artifact.SourcePath} {
				if normalizedName := normalizeArtifactName(name); normalizedName != "" {
					artifactNames[normalizedName] = true
				}
			}
		}
	}
	return callIDs, artifactIDs, artifactNames
}

func storedArtifactBelongsToResults(stored entity.Artifact, callIDs map[string]bool, artifactIDs map[string]bool, artifactNames map[string]bool) bool {
	if len(artifactIDs) > 0 && artifactIDs[stored.ID] {
		return true
	}
	if len(callIDs) > 0 && callIDs[stored.CallID] {
		return true
	}
	if len(artifactNames) > 0 {
		for _, name := range []string{stored.Filename, stored.SourcePath, stored.StoragePath} {
			if artifactNames[normalizeArtifactName(name)] {
				return true
			}
		}
	}
	return false
}

func normalizeArtifactName(value string) string {
	value = strings.TrimSpace(strings.ToLower(value))
	if value == "" {
		return ""
	}
	value = strings.ReplaceAll(value, "\\", "/")
	parts := strings.Split(value, "/")
	return parts[len(parts)-1]
}

func artifactHasDownload(artifact agentArtifact) bool {
	return strings.TrimSpace(artifact.DownloadURL) != "" || strings.TrimSpace(artifact.ID) != ""
}

func formatRequestedDataContents(userRequest string, results []specialistResult) string {
	if !detectDeliveryIntent(userRequest).Data {
		return ""
	}
	var builder strings.Builder
	for _, result := range results {
		normalized := normalizeAgentOutput(result.Content)
		if normalized.DataRecords == 0 {
			continue
		}
		block := formatStructuredDataForChat(result.Content, userWantsFullDelivery(userRequest))
		if block == "" {
			continue
		}
		if builder.Len() == 0 {
			builder.WriteString("Structured data returned:\n\n")
		}
		builder.WriteString("### ")
		builder.WriteString(nonEmptyString(result.AgentName, result.Role, "Agent"))
		if result.Purpose != "" {
			builder.WriteString(" - ")
			builder.WriteString(result.Purpose)
		}
		builder.WriteString("\n\n")
		builder.WriteString(block)
		builder.WriteString("\n\n")
	}
	return strings.TrimSpace(builder.String())
}

func formatStructuredDataForChat(content string, full bool) string {
	var parsed map[string]any
	source := strings.TrimSpace(content)
	if err := json.Unmarshal([]byte(source), &parsed); err != nil {
		extracted := extractJSONObject(source)
		if err := json.Unmarshal([]byte(extracted), &parsed); err != nil {
			return ""
		}
	}
	key, items := firstStructuredRecordArray(parsed)
	if key == "" || len(items) == 0 {
		return ""
	}
	limit := len(items)
	if !full && limit > 20 {
		limit = 20
	}
	payload := map[string]any{
		key: items[:limit],
	}
	if limit < len(items) {
		payload["_note"] = fmt.Sprintf("showing %d of %d records; full dataset is available in Timeline / Workspace", limit, len(items))
	}
	data, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return ""
	}
	display, truncated := truncateRunesWithFlag(string(data), chatArtifactContentLimit)
	var builder strings.Builder
	builder.WriteString(fmt.Sprintf("%d %s record(s)\n", len(items), key))
	builder.WriteString("```json\n")
	builder.WriteString(display)
	builder.WriteString("\n```\n")
	if truncated {
		builder.WriteString("Dataset is longer than the chat display limit; full content is available in Timeline / Workspace.")
	}
	return strings.TrimSpace(builder.String())
}

func firstStructuredRecordArray(parsed map[string]any) (string, []any) {
	return firstStructuredRecordArrayDepth(parsed, 0)
}

func firstStructuredRecordArrayDepth(parsed map[string]any, depth int) (string, []any) {
	if depth > 4 {
		return "", nil
	}
	for _, key := range []string{"scientists", "records", "items", "data", "results"} {
		items, ok := parsed[key].([]any)
		if ok && len(items) > 0 {
			return key, items
		}
	}
	for _, key := range []string{"data", "result", "payload", "output", "response"} {
		nested, ok := parsed[key].(map[string]any)
		if !ok || len(nested) == 0 {
			continue
		}
		if nestedKey, items := firstStructuredRecordArrayDepth(nested, depth+1); nestedKey != "" {
			return nestedKey, items
		}
	}
	for _, value := range parsed {
		nested, ok := value.(map[string]any)
		if !ok || len(nested) == 0 {
			continue
		}
		if nestedKey, items := firstStructuredRecordArrayDepth(nested, depth+1); nestedKey != "" {
			return nestedKey, items
		}
	}
	return "", nil
}

func userWantsFullDelivery(userRequest string) bool {
	value := strings.ToLower(strings.TrimSpace(userRequest))
	return containsAny(value, "full", "complete", "all", "everything", "entire", "ครบ", "ทั้งหมด", "เต็ม", "ทุก")
}

func formatRoleDeliverySection(title string, results []specialistResult, hints ...string) string {
	var builder strings.Builder
	for _, result := range results {
		value := strings.ToLower(strings.TrimSpace(result.AgentName + " " + result.Role + " " + result.Purpose))
		if !containsAny(value, hints...) {
			continue
		}
		content := summarizeResultContent(result, 6000)
		if strings.TrimSpace(content) == "" {
			continue
		}
		if builder.Len() == 0 {
			builder.WriteString(title)
			builder.WriteString(":\n\n")
		}
		builder.WriteString("### ")
		builder.WriteString(nonEmptyString(result.AgentName, result.Role, "Agent"))
		if result.Purpose != "" {
			builder.WriteString(" - ")
			builder.WriteString(result.Purpose)
		}
		builder.WriteString("\n")
		builder.WriteString(content)
		builder.WriteString("\n\n")
	}
	return strings.TrimSpace(builder.String())
}

func userLikelyWantsArtifactContent(userRequest string) bool {
	value := strings.ToLower(strings.TrimSpace(userRequest))
	if value == "" {
		return false
	}
	return containsAny(value,
		"html", "css", "javascript", " js", "typescript", " ts", "code", "source", "landing page", "website", "web page",
		"json", "csv", "markdown", "report", "file", "artifact", "summary", "summarize", "news", "digest", "vulnerability", "security", "cve",
		"show", "display", "include", "return", "create", "build", "make",
		"ข่าว", "สรุป", "รายงาน", "ช่องโหว่", "ความปลอดภัย",
		"โค้ด", "ไฟล์", "แสดง", "โชว์", "เอามา", "ทำเป็น", "สร้าง", "เว็บ", "หน้าเว็บ", "รายงาน",
	)
}

func artifactShouldBeShownInChat(userRequest string, artifact agentArtifact) bool {
	if strings.TrimSpace(artifact.Content) == "" && strings.TrimSpace(artifact.ContentBase64) == "" {
		return false
	}
	artifactType := strings.ToLower(strings.TrimSpace(artifact.Type))
	path := strings.ToLower(strings.TrimSpace(artifact.Path))
	mimeType := strings.ToLower(strings.TrimSpace(artifact.MIMEType))
	request := strings.ToLower(strings.TrimSpace(userRequest))
	if containsAny(artifactType, "html", "css", "javascript", "typescript", "code", "json", "csv", "markdown", "md", "report", "dataset", "command_output", "text") {
		return true
	}
	if containsAny(mimeType, "text/", "json", "javascript", "markdown", "csv", "xml", "yaml") {
		return true
	}
	if containsAny(path, ".html", ".css", ".js", ".ts", ".json", ".csv", ".md", ".txt") {
		return true
	}
	return containsAny(request, "content", "contents", "full", "ทั้งหมด", "เต็ม", "เนื้อหา")
}

func answerContainsArtifactContent(answer string, results []specialistResult) bool {
	normalizedAnswer := strings.TrimSpace(answer)
	if normalizedAnswer == "" {
		return false
	}
	for _, result := range results {
		normalized := normalizeAgentOutput(result.Content)
		for _, artifact := range normalized.Artifacts {
			content := strings.TrimSpace(artifactInlineTextContent(artifact))
			if content == "" {
				continue
			}
			probe := content
			if len([]rune(probe)) > 120 {
				probe = string([]rune(probe)[:120])
			}
			if probe != "" && strings.Contains(normalizedAnswer, probe) {
				return true
			}
		}
	}
	return false
}

func answerContainsDelivery(answer string, appendix string, results []specialistResult) bool {
	normalizedAnswer := strings.TrimSpace(answer)
	if normalizedAnswer == "" {
		return false
	}
	if appendix != "" {
		lines := strings.Split(appendix, "\n")
		for _, line := range lines {
			line = strings.TrimSpace(line)
			if strings.HasPrefix(line, "### ") && strings.Contains(normalizedAnswer, strings.TrimPrefix(line, "### ")) {
				return true
			}
		}
	}
	return answerContainsArtifactContent(answer, results)
}

func artifactInlineTextContent(artifact agentArtifact) string {
	content := strings.TrimSpace(artifact.Content)
	if content != "" {
		return content
	}
	encoded := strings.TrimSpace(artifact.ContentBase64)
	if encoded == "" || !artifactLooksTextual(artifact) {
		return ""
	}
	compact := strings.NewReplacer("\n", "", "\r", "", "\t", "", " ", "").Replace(encoded)
	decoded, err := base64.StdEncoding.DecodeString(compact)
	if err != nil {
		decoded, err = base64.RawStdEncoding.DecodeString(compact)
	}
	if err != nil || len(decoded) == 0 || !utf8.Valid(decoded) {
		return ""
	}
	return string(decoded)
}

func artifactLooksTextual(artifact agentArtifact) bool {
	artifactType := strings.ToLower(strings.TrimSpace(artifact.Type))
	path := strings.ToLower(strings.TrimSpace(artifact.Path))
	mimeType := strings.ToLower(strings.TrimSpace(artifact.MIMEType))
	if containsAny(artifactType, "html", "css", "javascript", "typescript", "code", "json", "csv", "markdown", "md", "report", "dataset", "command_output", "text", "xml", "yaml", "yml") {
		return true
	}
	if containsAny(mimeType, "text/", "json", "javascript", "markdown", "csv", "xml", "yaml") {
		return true
	}
	return containsAny(path, ".html", ".css", ".js", ".ts", ".json", ".csv", ".md", ".txt", ".xml", ".yaml", ".yml")
}

func codeFenceLanguage(artifact agentArtifact) string {
	artifactType := strings.ToLower(strings.TrimSpace(artifact.Type))
	path := strings.ToLower(strings.TrimSpace(artifact.Path))
	switch {
	case artifactType == "html" || strings.HasSuffix(path, ".html"):
		return "html"
	case artifactType == "css" || strings.HasSuffix(path, ".css"):
		return "css"
	case artifactType == "javascript" || strings.HasSuffix(path, ".js"):
		return "javascript"
	case artifactType == "typescript" || strings.HasSuffix(path, ".ts"):
		return "typescript"
	case artifactType == "json" || strings.HasSuffix(path, ".json"):
		return "json"
	case artifactType == "csv" || strings.HasSuffix(path, ".csv"):
		return "csv"
	case artifactType == "markdown" || artifactType == "md" || strings.HasSuffix(path, ".md"):
		return "markdown"
	case strings.Contains(artifactType, "command"):
		return "text"
	default:
		return ""
	}
}

func buildDeliverySummaryAnswer(userRequest string, successful []specialistResult, failed []specialistResult, synthesisErr error) string {
	var builder strings.Builder
	builder.WriteString("Delivery summary\n\n")
	if synthesisErr != nil {
		builder.WriteString("Note: Hub final synthesis failed, so the backend is returning completed specialist deliverables directly.\n")
		builder.WriteString("Reason: ")
		builder.WriteString(synthesisErr.Error())
		builder.WriteString("\n\n")
	}
	if strings.TrimSpace(userRequest) != "" {
		builder.WriteString("Original request:\n")
		builder.WriteString(strings.TrimSpace(userRequest))
		builder.WriteString("\n\n")
	}
	if appendix := formatIntentDeliveryAppendix(userRequest, successful); appendix != "" {
		builder.WriteString(appendix)
		builder.WriteString("\n\n")
		if len(failed) == 0 && deliveryAppendixIsPrimaryAnswer(appendix) {
			return strings.TrimSpace(builder.String())
		}
	}

	builder.WriteString("Team results:\n\n")
	for _, result := range successful {
		builder.WriteString("## ")
		builder.WriteString(nonEmptyString(result.AgentName, result.Role, result.AgentID, "Agent"))
		if result.Role != "" {
			builder.WriteString(" (")
			builder.WriteString(result.Role)
			builder.WriteString(")")
		}
		builder.WriteString("\n")
		if result.Purpose != "" {
			builder.WriteString("Purpose: ")
			builder.WriteString(result.Purpose)
			builder.WriteString("\n")
		}
		if result.Score > 0 {
			builder.WriteString("Score: ")
			builder.WriteString(fmt.Sprintf("%.2f", result.Score))
			if result.Evaluation != "" {
				builder.WriteString(" - ")
				builder.WriteString(result.Evaluation)
			}
			builder.WriteString("\n")
		}
		builder.WriteString(summarizeResultContent(result, 5000))
		builder.WriteString("\n\n")
	}
	if len(failed) > 0 {
		builder.WriteString("Outstanding issues:\n")
		for _, result := range failed {
			builder.WriteString("- ")
			builder.WriteString(nonEmptyString(result.AgentName, result.Role, result.AgentID, "Agent"))
			if result.Purpose != "" {
				builder.WriteString(": ")
				builder.WriteString(result.Purpose)
			}
			if result.Content != "" {
				builder.WriteString(" - ")
				builder.WriteString(truncateRunes(result.Content, 220))
			}
			builder.WriteString("\n")
		}
		builder.WriteString("\n")
	}
	builder.WriteString("Full trace, raw requests/responses, workspace entries, jobs, and files are available in Timeline / Workspace / Chart / Jobs / Files.")
	return strings.TrimSpace(builder.String())
}

func deliveryAppendixIsPrimaryAnswer(appendix string) bool {
	return containsAny(appendix,
		"Generated file contents", "Generated files", "Structured data returned",
	)
}

func fallbackFinalAnswer(userRequest string, results []specialistResult, synthesisErr error) string {
	successful := make([]specialistResult, 0, len(results))
	failed := make([]specialistResult, 0)
	for _, result := range results {
		status := strings.ToLower(strings.TrimSpace(result.Status))
		if (status == "done" || status == "partial" || status == "warning") && strings.TrimSpace(result.Content) != "" && providerFailureFromOutput(result.Content) == nil {
			successful = append(successful, result)
			continue
		}
		if strings.TrimSpace(result.Content) != "" {
			failed = append(failed, result)
		}
	}
	if len(successful) == 0 {
		return ""
	}
	return buildDeliverySummaryAnswer(userRequest, successful, failed, synthesisErr)

	var builder strings.Builder
	builder.WriteString("สรุปผลจาก agent ที่ทำงานเสร็จแล้ว\n\n")
	if synthesisErr != nil {
		builder.WriteString("หมายเหตุ: ขั้นสรุปสุดท้ายของ Hub ใช้ AI ไม่สำเร็จ ระบบเลยไม่รัน workflow ซ้ำทั้งชุด แต่ส่งผลจริงจาก agent ที่ทำเสร็จแล้วกลับมาแทน\n")
		builder.WriteString("สาเหตุ: ")
		builder.WriteString(synthesisErr.Error())
		builder.WriteString("\n\n")
	}
	if strings.TrimSpace(userRequest) != "" {
		builder.WriteString("คำขอเดิม:\n")
		builder.WriteString(strings.TrimSpace(userRequest))
		builder.WriteString("\n\n")
	}
	builder.WriteString("ผลลัพธ์ที่ใช้ได้:\n\n")
	for _, result := range successful {
		builder.WriteString("## ")
		builder.WriteString(result.AgentName)
		if result.Role != "" {
			builder.WriteString(" (")
			builder.WriteString(result.Role)
			builder.WriteString(")")
		}
		builder.WriteString("\n")
		if result.Purpose != "" {
			builder.WriteString("Purpose: ")
			builder.WriteString(result.Purpose)
			builder.WriteString("\n")
		}
		if result.Score > 0 {
			builder.WriteString("Score: ")
			builder.WriteString(fmt.Sprintf("%.2f", result.Score))
			if result.Evaluation != "" {
				builder.WriteString(" - ")
				builder.WriteString(result.Evaluation)
			}
			builder.WriteString("\n")
		}
		builder.WriteString(summarizeResultContent(result, 5000))
		builder.WriteString("\n\n")
	}
	if len(failed) > 0 {
		builder.WriteString("งานที่ยังมีปัญหา:\n")
		for _, result := range failed {
			builder.WriteString("- ")
			builder.WriteString(nonEmptyString(result.AgentName, result.Role, result.AgentID, "Agent"))
			if result.Purpose != "" {
				builder.WriteString(": ")
				builder.WriteString(result.Purpose)
			}
			if result.Content != "" {
				builder.WriteString(" - ")
				builder.WriteString(truncateRunes(result.Content, 220))
			}
			builder.WriteString("\n")
		}
	}
	return appendRequestedArtifactContents(builder.String(), userRequest, successful)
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
- Do not browse, scrape, run terminal/code tools, or do new research while scoring. Judge only the provided specialist results and shared workspace.

User request:
%s

Shared workspace:
%s

Specialist results:
%s`, userRequest, blackboardSnapshot, formatSpecialistResultsForSynthesis(results))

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
		status := strings.ToLower(strings.TrimSpace(result.Status))
		if content == "" || status == "error" || strings.Contains(content, "agent error:") || strings.Contains(content, "agent unavailable:") || providerFailureFromOutput(result.Content) != nil {
			score = 0.1
		} else if status == "partial" || status == "warning" {
			score = 0.45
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

func truncateRunesWithFlag(text string, maxRunes int) (string, bool) {
	runes := []rune(strings.TrimSpace(text))
	if maxRunes <= 0 || len(runes) <= maxRunes {
		return string(runes), false
	}
	return string(runes[:maxRunes]), true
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

func (uc *ChatUseCase) hydrateRuntimeBlackboard(conversationID string, runtime *orchestrationRuntime) {
	if uc.taskRepo == nil || runtime == nil || runtime.jobID == "" || conversationID == "" {
		return
	}
	tasks, err := uc.taskRepo.GetTasksByConversationID(conversationID)
	if err != nil {
		return
	}
	for _, task := range tasks {
		if task.Kind != "blackboard" {
			continue
		}
		if normalizeReusableStatus(task.Status) == "" {
			continue
		}
		metadata := parseStringMetadata(task.Metadata)
		if metadata["job_id"] != runtime.jobID {
			continue
		}
		entry := blackboardEntry{
			ID:        task.ID,
			CallID:    task.CallID,
			Round:     task.Round,
			AgentName: task.FromAgent,
			Role:      task.ToRole,
			Category:  nonEmptyString(metadata["category"], inferBlackboardCategory(task.ToRole, task.Label)),
			Key:       nonEmptyString(metadata["key"], blackboardKey(task.FromAgent, task.Label, task.CallID)),
			Label:     task.Label,
			Content:   task.Detail,
			Status:    task.Status,
			Metadata:  metadata,
			Timestamp: task.CreatedAt.Format(time.RFC3339Nano),
		}
		runtime.addBlackboardEntry(entry)
	}
}

func parseStringMetadata(raw string) map[string]string {
	metadata := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return metadata
	}
	var stringMap map[string]string
	if err := json.Unmarshal([]byte(raw), &stringMap); err == nil {
		return stringMap
	}
	var anyMap map[string]any
	if err := json.Unmarshal([]byte(raw), &anyMap); err != nil {
		return metadata
	}
	for key, value := range anyMap {
		switch typed := value.(type) {
		case string:
			metadata[key] = typed
		default:
			metadata[key] = fmt.Sprintf("%v", typed)
		}
	}
	return metadata
}

func (uc *ChatUseCase) recordBlackboardEntry(conversationID string, emit OrchestrationEmitter, runtime *orchestrationRuntime, round int, callID string, agentName string, role string, key string, label string, content string, status string, extraMetadata ...map[string]string) {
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
			"role":   role,
			"label":  label,
			"key":    key,
			"job_id": runtime.jobID,
		},
		Timestamp: now.Format(time.RFC3339Nano),
	}
	entry.Metadata["category"] = entry.Category
	for _, metadata := range extraMetadata {
		for key, value := range metadata {
			if strings.TrimSpace(key) == "" || strings.TrimSpace(value) == "" {
				continue
			}
			entry.Metadata[key] = value
		}
	}

	runtime.addBlackboardEntry(entry)
	if emit != nil {
		_ = emit("hermes.blackboard.entry", entry)
	}
	uc.persistBlackboardEntry(conversationID, entry, now)
	uc.persistArtifactEntries(conversationID, entry, now)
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

func (uc *ChatUseCase) persistArtifactEntries(conversationID string, entry blackboardEntry, timestamp time.Time) {
	if uc.taskRepo == nil || conversationID == "" {
		return
	}
	if metadataFlagEnabled(entry.Metadata["skip_artifact_persist"]) {
		return
	}
	normalized := normalizeAgentOutput(entry.Content)
	if len(normalized.Artifacts) == 0 {
		return
	}
	for index, artifact := range normalized.Artifacts {
		if artifact.ID == "" {
			artifact.ID = artifactIDFromDownloadURL(artifact.DownloadURL)
		}
		storedArtifact := (*entity.Artifact)(nil)
		if uc.artifactUseCase != nil && (strings.TrimSpace(artifact.Content) != "" || strings.TrimSpace(artifact.ContentBase64) != "") {
			input := ArtifactCreateInput{
				ConversationID: conversationID,
				JobID:          entry.Metadata["job_id"],
				CallID:         entry.CallID,
				Round:          entry.Round,
				AgentName:      entry.AgentName,
				Role:           entry.Role,
				Filename:       artifact.Path,
				ArtifactType:   artifact.Type,
				MIMEType:       artifact.MIMEType,
				SourcePath:     nonEmptyString(artifact.SourcePath, artifact.Path),
				Purpose:        artifact.Purpose,
				Preview:        artifact.Preview,
				HowToRun:       artifact.HowToRun,
				Status:         entry.Status,
				Metadata: map[string]any{
					"blackboard_entry_id": entry.ID,
					"artifact_index":      index,
					"source":              "orchestration_output",
				},
			}
			var created *entity.Artifact
			var err error
			if strings.TrimSpace(artifact.ContentBase64) != "" {
				created, err = uc.artifactUseCase.CreateArtifactFromBase64(input, artifact.ContentBase64)
			} else {
				created, err = uc.artifactUseCase.CreateArtifactFromContent(input, artifact.Content)
			}
			if err == nil {
				storedArtifact = created
				artifact.ID = created.ID
				artifact.Path = created.Filename
				artifact.Type = nonEmptyString(created.ArtifactType, artifact.Type)
				artifact.MIMEType = created.MIMEType
				artifact.SizeBytes = created.SizeBytes
				artifact.Checksum = created.ChecksumSHA256
				artifact.DownloadURL = uc.artifactUseCase.DownloadURL(created.ID)
				artifact.SourcePath = created.SourcePath
			}
		}
		artifactForMetadata := artifact
		if storedArtifact != nil {
			artifactForMetadata.Content = ""
			artifactForMetadata.ContentBase64 = ""
			if artifactForMetadata.Preview == "" {
				artifactForMetadata.Preview = storedArtifact.Preview
			}
		}
		metadata := map[string]any{
			"blackboard_entry_id": entry.ID,
			"job_id":              entry.Metadata["job_id"],
			"call_id":             entry.CallID,
			"agent_name":          entry.AgentName,
			"role":                entry.Role,
			"artifact_index":      fmt.Sprintf("%d", index),
			"artifact":            artifactForMetadata,
		}
		if artifactForMetadata.ID != "" {
			metadata["artifact_id"] = artifactForMetadata.ID
		}
		if artifactForMetadata.DownloadURL != "" {
			metadata["download_url"] = artifactForMetadata.DownloadURL
		}
		if artifactForMetadata.SizeBytes > 0 {
			metadata["size_bytes"] = artifactForMetadata.SizeBytes
		}
		if artifactForMetadata.MIMEType != "" {
			metadata["mime_type"] = artifactForMetadata.MIMEType
		}
		if artifactForMetadata.Checksum != "" {
			metadata["checksum_sha256"] = artifactForMetadata.Checksum
		}
		if storedArtifact != nil {
			metadata["artifact_id"] = storedArtifact.ID
			metadata["download_url"] = uc.artifactUseCase.DownloadURL(storedArtifact.ID)
			metadata["storage"] = "backend"
			metadata["size_bytes"] = storedArtifact.SizeBytes
			metadata["mime_type"] = storedArtifact.MIMEType
			metadata["checksum_sha256"] = storedArtifact.ChecksumSHA256
		}
		metadataBytes, _ := json.Marshal(metadata)
		detail := strings.TrimSpace(artifact.Content)
		if storedArtifact != nil {
			detail = strings.TrimSpace(storedArtifact.Preview)
		}
		if detail == "" {
			detail = strings.TrimSpace(artifact.Preview)
		}
		if detail == "" {
			detail = strings.TrimSpace(artifact.Purpose)
		}
		if detail == "" {
			detail = strings.TrimSpace(artifact.Path)
		}
		task := &entity.Task{
			ID:             uuid.New().String(),
			ConversationID: conversationID,
			CallID:         entry.CallID,
			Round:          entry.Round,
			Kind:           "artifact",
			Status:         entry.Status,
			FromAgent:      entry.AgentName,
			ToRole:         entry.Role,
			Label:          nonEmptyString(artifact.Path, artifact.Purpose, fmt.Sprintf("Artifact %d", index+1)),
			Detail:         compactBlackboardContent(detail),
			Metadata:       string(metadataBytes),
			CreatedAt:      timestamp,
			UpdatedAt:      timestamp,
			CompletedAt:    &timestamp,
		}
		_ = uc.taskRepo.CreateTask(task)
	}
}

func skipArtifactPersistMetadata() map[string]string {
	return map[string]string{"skip_artifact_persist": "true"}
}

func skipArtifactPersistUnlessInlineContent(content string) map[string]string {
	normalized := normalizeAgentOutput(content)
	for _, artifact := range normalized.Artifacts {
		if strings.TrimSpace(artifact.Content) != "" || strings.TrimSpace(artifact.ContentBase64) != "" {
			return nil
		}
	}
	return skipArtifactPersistMetadata()
}

func metadataFlagEnabled(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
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
	payloadProfile := profileMessages(messages)
	request := any(map[string]any{
		"messages":        messages,
		"stream":          stream,
		"payload_profile": payloadProfile,
		"note":            "AI service does not expose HTTP request debug metadata.",
	})
	if debugger, ok := aiService.(service.RequestDebuggableAIService); ok {
		request = debugger.DebugRequest(messages, stream)
	}
	payload := map[string]any{
		"label":           audit.Label,
		"attempt":         attempt,
		"payload_profile": payloadProfile,
		"request":         request,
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

func (uc *ChatUseCase) emitLargePayloadWarning(emit OrchestrationEmitter, audit *aiCallAuditContext, profile messagePayloadProfile, timeout time.Duration) {
	if audit == nil || profile.TokenEstimate < largeAgentPayloadWarnTokens {
		return
	}
	detail := fmt.Sprintf(
		"Estimated input size is ~%d tokens across %d message(s) and %d character(s). This is above the warning threshold of %d tokens and may make the provider slow or timeout. Timeout for this call is %s. The request is still sent with the full current workspace context.",
		profile.TokenEstimate,
		profile.MessageCount,
		profile.CharCount,
		largeAgentPayloadWarnTokens,
		timeout,
	)
	uc.emitMonitorCallEvent(
		audit.ConversationID,
		emit,
		audit.Round,
		"context",
		"warning",
		audit.CallID,
		audit.ParentCallID,
		audit.FromAgent,
		audit.ToAgent,
		audit.ToRole,
		"Large AI request payload",
		detail,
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
		"label":                   audit.Label,
		"attempt":                 attempt,
		"duration_ms":             trace.DurationMS,
		"estimated_output_tokens": estimateTokens(output),
		"output":                  output,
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
