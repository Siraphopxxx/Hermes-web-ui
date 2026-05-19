package usecase

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	adapterRepo "hermes-backend/internal/adapter/repository"
	"hermes-backend/internal/domain/entity"
	domainRepository "hermes-backend/internal/domain/repository"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestNormalizeOrchestrationMode(t *testing.T) {
	tests := map[string]orchestrationMode{
		"":         orchestrationModeAuto,
		"unknown":  orchestrationModeAuto,
		"parallel": orchestrationModeParallel,
		"PIPELINE": orchestrationModePipeline,
		" debate ": orchestrationModeDebate,
		"voting":   orchestrationModeVoting,
	}

	for input, expected := range tests {
		if got := normalizeOrchestrationMode(input); got != expected {
			t.Fatalf("normalizeOrchestrationMode(%q) = %q, want %q", input, got, expected)
		}
	}
}

func TestSanitizeTasksAssignsIDsAndFiltersDependencies(t *testing.T) {
	agents := []entity.Agent{
		{ID: "coder", Name: "Coder", Role: "coder", Capabilities: "code,go"},
		{ID: "reviewer", Name: "Reviewer", Role: "reviewer", Capabilities: "review"},
	}
	tasks := []orchestrationTask{
		{ID: "Build API", AgentID: "coder", Purpose: "Build", Prompt: "Build it", RequiredCapabilities: []string{"code"}},
		{ID: "Review API", AgentID: "reviewer", Purpose: "Review", Prompt: "Review it", DependsOn: []string{"build_api", "missing", "review_api"}},
	}

	got := sanitizeTasksWithLimit(tasks, agents, 3, nil)
	if len(got) != 2 {
		t.Fatalf("got %d tasks, want 2", len(got))
	}
	if got[0].ID != "build_api" {
		t.Fatalf("first task id = %q, want build_api", got[0].ID)
	}
	if len(got[1].DependsOn) != 1 || got[1].DependsOn[0] != "build_api" {
		t.Fatalf("dependencies = %#v, want [build_api]", got[1].DependsOn)
	}
}

func TestAgentConfigUsesDefaultsAndCapsOverrides(t *testing.T) {
	got := agentConfig(entity.Agent{})
	if got.MaxDepth != defaultNestedAgentDepth || got.MaxChildCalls != defaultChildCallsPerAgent || got.MaxParallelCalls != defaultParallelCallsPerAgent || got.Timeout != agentCallTimeout || !got.DelegationEnabled {
		t.Fatalf("default config = %#v", got)
	}

	got = agentConfig(entity.Agent{
		MaxDepth:         99,
		MaxChildCalls:    99,
		MaxParallelCalls: 99,
		TimeoutSeconds:   7,
		DelegationPolicy: "disabled",
	})
	if got.MaxDepth != maxNestedAgentDepth {
		t.Fatalf("MaxDepth = %d, want capped %d", got.MaxDepth, maxNestedAgentDepth)
	}
	if got.MaxChildCalls != maxChildCallsPerAgent || got.MaxParallelCalls != maxParallelCallsPerAgent {
		t.Fatalf("child/parallel = %d/%d, want capped %d/%d", got.MaxChildCalls, got.MaxParallelCalls, maxChildCallsPerAgent, maxParallelCallsPerAgent)
	}
	if got.Timeout != 7*time.Second {
		t.Fatalf("Timeout = %s, want 7s", got.Timeout)
	}
	if got.DelegationEnabled {
		t.Fatal("DelegationEnabled = true, want false")
	}
}

func TestSelectedAgentActsAsOrchestrationParentEvenWhenNotMarkedHub(t *testing.T) {
	uc, _, agentRepo, _, _ := newOrchestrationTestHarness(t, "")

	now := time.Now()
	registeredHub := entity.Agent{ID: "registered-hub", Name: "Registered Hub", URL: "http://example.test", Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	selectedCoder := entity.Agent{ID: "selected-coder", Name: "Selected Coder", URL: "http://example.test", Model: "test", Role: "coder", IsHub: false, CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{registeredHub, selectedCoder} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	resolvedID, err := uc.ResolveHubAgentID(selectedCoder.ID)
	if err != nil {
		t.Fatalf("resolve parent: %v", err)
	}
	if resolvedID != selectedCoder.ID {
		t.Fatalf("resolved parent = %q, want selected agent %q", resolvedID, selectedCoder.ID)
	}

	defaultID, err := uc.ResolveHubAgentID("")
	if err != nil {
		t.Fatalf("resolve default parent: %v", err)
	}
	if defaultID != "" {
		t.Fatalf("default parent = %q, want default service with no agent id", defaultID)
	}

	delegates := filterDelegateAgents([]entity.Agent{registeredHub, selectedCoder}, &selectedCoder)
	if len(delegates) != 1 || delegates[0].ID != registeredHub.ID {
		t.Fatalf("delegates = %#v, want registered hub available as delegate and selected parent excluded", delegates)
	}
}

func TestDependenciesSatisfied(t *testing.T) {
	completed := map[string]bool{"a": true, "b": true}
	if !dependenciesSatisfied([]string{"a", "b"}, completed) {
		t.Fatal("expected dependencies to be satisfied")
	}
	if dependenciesSatisfied([]string{"a", "c"}, completed) {
		t.Fatal("expected dependencies not to be satisfied")
	}
}

func TestOrchestrateMessageParallelE2EWithDurableJobAndReplay(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("database handle: %v", err)
	}
	sqlDB.SetMaxOpenConns(1)
	if err := db.AutoMigrate(&entity.Conversation{}, &entity.Message{}, &entity.Agent{}, &entity.Task{}, &entity.OrchestrationJob{}, &entity.AgentUsage{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}

	hubServer := newHermesTestServer(func(input string) string {
		switch {
		case containsAll(input, "Return strict JSON only", `"tasks"`):
			return `{"tasks":[{"id":"code","agent_id":"coder","purpose":"Code review","prompt":"Inspect code path","depends_on":[],"required_capabilities":["code"]},{"id":"research","agent_id":"researcher","purpose":"Research","prompt":"Find context","depends_on":[],"required_capabilities":["research"]}]}`
		case containsAll(input, `"scores"`, "Specialist results"):
			return `{"scores":[{"call_id":"ignored","agent_name":"Coder","score":0.8,"reason":"useful"}]}`
		default:
			return "final synthesized answer"
		}
	})
	defer hubServer.Close()

	coderServer := newHermesTestServer(func(input string) string { return "coder result" })
	defer coderServer.Close()
	researcherServer := newHermesTestServer(func(input string) string { return "researcher result" })
	defer researcherServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)

	hub := entity.Agent{ID: "hub", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto"}
	coder := entity.Agent{ID: "coder", Name: "Coder", URL: coderServer.URL, Model: "test", Role: "coder", Capabilities: "code", DelegationPolicy: "disabled"}
	researcher := entity.Agent{ID: "researcher", Name: "Researcher", URL: researcherServer.URL, Model: "test", Role: "researcher", Capabilities: "research", DelegationPolicy: "disabled"}
	for _, agent := range []entity.Agent{hub, coder, researcher} {
		agent.CreatedAt = time.Now()
		agent.UpdatedAt = time.Now()
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	convID := "conv-e2e"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "e2e", CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "parallel", []map[string]string{{"role": "user", "content": "Do work in parallel"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	if answer != "final synthesized answer" {
		t.Fatalf("answer = %q", answer)
	}

	jobs, err := orchestrationRepo.GetJobsByConversationID(convID)
	if err != nil {
		t.Fatalf("jobs: %v", err)
	}
	if len(jobs) != 1 || jobs[0].Status != "completed" {
		t.Fatalf("jobs = %#v, want one completed job", jobs)
	}

	replay, err := uc.GetOrchestrationReplay(convID)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if len(replay.Tasks) == 0 {
		t.Fatal("expected durable replay tasks")
	}
}

func TestActiveOrchestrationJobCancelStopsInFlightHermesRequest(t *testing.T) {
	assertActiveJobControlStopsInFlight(t, "cancel", "cancelled")
}

func TestActiveOrchestrationJobPauseStopsInFlightHermesRequest(t *testing.T) {
	assertActiveJobControlStopsInFlight(t, "pause", "paused")
}

func TestPauseResumeQueuedOrchestrationJob(t *testing.T) {
	uc, convRepo, agentRepo, _, orchestrationRepo := newOrchestrationTestHarness(t, "")

	now := time.Now()
	hub := entity.Agent{ID: "hub-pause-resume", Name: "Hub", URL: "http://example.test", Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	if err := agentRepo.CreateAgent(&hub); err != nil {
		t.Fatalf("create hub: %v", err)
	}
	convID := "conv-pause-resume"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "pause-resume", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	job, err := uc.EnqueueOrchestrationJob(convID, hub.ID, "parallel", []map[string]string{{"role": "user", "content": "wait for me"}})
	if err != nil {
		t.Fatalf("enqueue job: %v", err)
	}

	paused, err := uc.PauseOrchestrationJob(job.ID)
	if err != nil {
		t.Fatalf("pause queued job: %v", err)
	}
	if paused.Status != "paused" {
		t.Fatalf("paused status = %q, want paused", paused.Status)
	}

	resumed, err := uc.ResumeOrchestrationJob(job.ID)
	if err != nil {
		t.Fatalf("resume queued job: %v", err)
	}
	if resumed.Status != "queued" {
		t.Fatalf("resumed status = %q, want queued", resumed.Status)
	}

	stored, err := orchestrationRepo.GetJobByID(job.ID)
	if err != nil {
		t.Fatalf("get stored job: %v", err)
	}
	if stored.Status != "queued" {
		t.Fatalf("stored status = %q, want queued", stored.Status)
	}
}

func TestDAGDoesNotRunDependentTaskAfterDependencyFailure(t *testing.T) {
	uc, convRepo, agentRepo, _, _ := newOrchestrationTestHarness(t, "")

	failingServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer failingServer.Close()

	dependentCalled := false
	dependentServer := newHermesTestServer(func(input string) string {
		dependentCalled = true
		return "dependent should not run"
	})
	defer dependentServer.Close()

	now := time.Now()
	hub := entity.Agent{ID: "hub-dag-fail", Name: "Hub", URL: failingServer.URL, Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	first := entity.Agent{ID: "first-fail", Name: "First", URL: failingServer.URL, Model: "test", Role: "researcher", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	second := entity.Agent{ID: "second-dependent", Name: "Second", URL: dependentServer.URL, Model: "test", Role: "coder", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, first, second} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}
	convID := "conv-dag-fail"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "dag-fail", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-dag-fail"}
	results := uc.runDAGAgentTasks(convID, nil, 1, runtime.jobID, "Hub", []entity.Agent{first, second}, "do work", []orchestrationTask{
		{ID: "first", AgentID: first.ID, Purpose: "fail first", Prompt: "fail"},
		{ID: "second", AgentID: second.ID, Purpose: "depends on first", Prompt: "should not run", DependsOn: []string{"first"}},
	}, 1, map[string]bool{}, runtime, 1)

	if dependentCalled {
		t.Fatal("dependent task ran even though its dependency failed")
	}
	if len(results) != 1 || results[0].TaskID != "first" || results[0].Status != "error" {
		t.Fatalf("results = %#v, want only failed first task", results)
	}
}

func TestPipelineRunsIndependentTasksInPlanOrder(t *testing.T) {
	uc, convRepo, agentRepo, _, _ := newOrchestrationTestHarness(t, "")

	var mu sync.Mutex
	order := []string{}
	serverFor := func(name string) *httptest.Server {
		return newHermesTestServer(func(input string) string {
			mu.Lock()
			order = append(order, name)
			mu.Unlock()
			return name + " result"
		})
	}
	firstServer := serverFor("first")
	defer firstServer.Close()
	secondServer := serverFor("second")
	defer secondServer.Close()

	now := time.Now()
	hub := entity.Agent{ID: "hub-pipeline-order", Name: "Hub", URL: firstServer.URL, Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	first := entity.Agent{ID: "pipeline-first", Name: "First", URL: firstServer.URL, Model: "test", Role: "researcher", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	second := entity.Agent{ID: "pipeline-second", Name: "Second", URL: secondServer.URL, Model: "test", Role: "coder", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, first, second} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}
	convID := "conv-pipeline-order"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "pipeline-order", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-pipeline-order"}
	results := uc.runDAGAgentTasks(convID, nil, 1, runtime.jobID, "Hub", []entity.Agent{first, second}, "do work", []orchestrationTask{
		{ID: "first", AgentID: first.ID, Purpose: "first task", Prompt: "first"},
		{ID: "second", AgentID: second.ID, Purpose: "second task", Prompt: "second"},
	}, 1, map[string]bool{}, runtime, 1)

	if len(results) != 2 {
		t.Fatalf("got %d results, want 2", len(results))
	}
	if strings.Join(order, ",") != "first,second" {
		t.Fatalf("execution order = %#v, want [first second]", order)
	}
}

func TestRetryCleansPreviousAttemptTrace(t *testing.T) {
	uc, convRepo, agentRepo, taskRepo, orchestrationRepo := newOrchestrationTestHarness(t, "")

	now := time.Now()
	hub := entity.Agent{ID: "hub-retry-clean", Name: "Hub", URL: "http://example.test", Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	if err := agentRepo.CreateAgent(&hub); err != nil {
		t.Fatalf("create hub: %v", err)
	}
	convID := "conv-retry-clean"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "retry-clean", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	requestJSON, err := marshalJobRequest(hub.ID, "parallel", []map[string]string{{"role": "user", "content": "retry"}})
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	job := &entity.OrchestrationJob{
		ID:             "job-retry-clean",
		ConversationID: convID,
		AgentID:        hub.ID,
		Mode:           "parallel",
		Status:         "failed",
		MaxAttempts:    2,
		RequestJSON:    requestJSON,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	if err := orchestrationRepo.CreateJob(job); err != nil {
		t.Fatalf("create job: %v", err)
	}
	for _, task := range []entity.Task{
		{ID: "root-task", ConversationID: convID, CallID: job.ID, Kind: "plan", Status: "done", Label: "root", CreatedAt: now, UpdatedAt: now},
		{ID: "child-task", ConversationID: convID, CallID: "child-call", ParentCallID: job.ID, Kind: "handoff", Status: "done", Label: "child", CreatedAt: now, UpdatedAt: now},
		{ID: "grand-task", ConversationID: convID, CallID: "grand-call", ParentCallID: "child-call", Kind: "handoff", Status: "done", Label: "grand", CreatedAt: now, UpdatedAt: now},
	} {
		if err := taskRepo.CreateTask(&task); err != nil {
			t.Fatalf("create task %s: %v", task.ID, err)
		}
	}

	retried, err := uc.RetryOrchestrationJob(job.ID)
	if err != nil {
		t.Fatalf("retry job: %v", err)
	}
	if retried.Status != "queued" {
		t.Fatalf("retried status = %q, want queued", retried.Status)
	}
	tasks, err := taskRepo.GetTasksByConversationID(convID)
	if err != nil {
		t.Fatalf("get tasks: %v", err)
	}
	if len(tasks) != 0 {
		t.Fatalf("tasks after retry cleanup = %#v, want none", tasks)
	}
}

func assertActiveJobControlStopsInFlight(t *testing.T, action string, wantStatus string) {
	t.Helper()

	requestStarted := make(chan struct{})
	releaseServer := make(chan struct{})
	var startedOnce sync.Once
	var releaseOnce sync.Once

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" {
			http.NotFound(w, r)
			return
		}
		startedOnce.Do(func() { close(requestStarted) })
		select {
		case <-releaseServer:
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":     "resp-late",
				"status": "completed",
				"output": []map[string]any{{
					"type": "message",
					"role": "assistant",
					"content": []map[string]string{{
						"type": "output_text",
						"text": "late response",
					}},
				}},
			})
		case <-r.Context().Done():
		}
	}))
	defer func() {
		releaseOnce.Do(func() { close(releaseServer) })
		server.Close()
	}()

	uc, convRepo, agentRepo, _, orchestrationRepo := newOrchestrationTestHarness(t, server.URL)

	now := time.Now()
	hub := entity.Agent{ID: "hub-" + action, Name: "Hub", URL: server.URL, Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	if err := agentRepo.CreateAgent(&hub); err != nil {
		t.Fatalf("create hub: %v", err)
	}
	convID := "conv-" + action
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: action, CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	job, err := uc.EnqueueOrchestrationJob(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "block until controlled"}})
	if err != nil {
		t.Fatalf("enqueue job: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		done <- uc.processOrchestrationJob(job.ID)
	}()

	select {
	case <-requestStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Hermes request to start")
	}

	switch action {
	case "cancel":
		if _, err := uc.CancelOrchestrationJob(job.ID); err != nil {
			t.Fatalf("cancel job: %v", err)
		}
	case "pause":
		if _, err := uc.PauseOrchestrationJob(job.ID); err != nil {
			t.Fatalf("pause job: %v", err)
		}
	default:
		t.Fatalf("unsupported action %q", action)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("process job returned error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for job processor to finish")
	}
	releaseOnce.Do(func() { close(releaseServer) })

	stored, err := orchestrationRepo.GetJobByID(job.ID)
	if err != nil {
		t.Fatalf("get stored job: %v", err)
	}
	if stored.Status != wantStatus {
		t.Fatalf("stored status = %q, want %q; last_error=%q", stored.Status, wantStatus, stored.LastError)
	}
}

func newOrchestrationTestHarness(t *testing.T, defaultURL string) (*ChatUseCase, domainRepository.ConversationRepository, domainRepository.AgentRepository, domainRepository.TaskRepository, domainRepository.OrchestrationRepository) {
	t.Helper()

	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		t.Fatalf("database handle: %v", err)
	}
	sqlDB.SetMaxOpenConns(1)

	if err := db.AutoMigrate(&entity.Conversation{}, &entity.Message{}, &entity.Agent{}, &entity.Task{}, &entity.OrchestrationJob{}, &entity.AgentUsage{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)
	uc := NewChatUseCase(adapterRepo.NewHermesRepository(defaultURL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)

	return uc, convRepo, agentRepo, taskRepo, orchestrationRepo
}

func newHermesTestServer(reply func(input string) string) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/responses" {
			http.NotFound(w, r)
			return
		}
		var request struct {
			Input []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"input"`
		}
		_ = json.NewDecoder(r.Body).Decode(&request)
		joined := ""
		for _, input := range request.Input {
			joined += "\n" + input.Content
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":     "resp-test",
			"status": "completed",
			"output": []map[string]any{{
				"type": "message",
				"role": "assistant",
				"content": []map[string]string{{
					"type": "output_text",
					"text": reply(joined),
				}},
			}},
		})
	}))
}

func containsAll(value string, parts ...string) bool {
	for _, part := range parts {
		if !strings.Contains(value, part) {
			return false
		}
	}
	return true
}
