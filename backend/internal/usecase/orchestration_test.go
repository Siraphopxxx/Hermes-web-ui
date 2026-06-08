package usecase

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	adapterRepo "hermes-backend/internal/adapter/repository"
	adapterStorage "hermes-backend/internal/adapter/storage"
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

func TestNormalizeOrchestrationJobTimeout(t *testing.T) {
	tests := []struct {
		name    string
		seconds int
		want    time.Duration
	}{
		{name: "default", seconds: 0, want: orchestrationJobTimeout},
		{name: "minimum", seconds: 1, want: minOrchestrationJobTimeout},
		{name: "requested", seconds: 1800, want: 30 * time.Minute},
		{name: "maximum", seconds: 999999, want: maxOrchestrationJobTimeout},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := normalizeOrchestrationJobTimeout(tt.seconds); got != tt.want {
				t.Fatalf("normalizeOrchestrationJobTimeout(%d) = %s, want %s", tt.seconds, got, tt.want)
			}
		})
	}
}

func TestMarshalJobRequestIncludesTimeout(t *testing.T) {
	got, err := marshalJobRequest("agent-1", "parallel", []map[string]string{
		{"role": "user", "content": "run scheduled job"},
	}, 3600)
	if err != nil {
		t.Fatalf("marshal job request: %v", err)
	}

	var payload orchestrationJobRequest
	if err := json.Unmarshal([]byte(got), &payload); err != nil {
		t.Fatalf("unmarshal job request: %v", err)
	}
	if payload.TimeoutSeconds != 3600 {
		t.Fatalf("TimeoutSeconds = %d, want 3600", payload.TimeoutSeconds)
	}
	if payload.Mode != "parallel" {
		t.Fatalf("Mode = %q, want parallel", payload.Mode)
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

	got = agentConfig(entity.Agent{TimeoutSeconds: 10_000_000})
	if got.Timeout != maxOrchestrationJobTimeout {
		t.Fatalf("huge TimeoutSeconds = %s, want capped %s", got.Timeout, maxOrchestrationJobTimeout)
	}
}

func TestEffectiveAgentCallTimeoutUsesParentDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	got := effectiveAgentCallTimeout(ctx, maxOrchestrationJobTimeout)
	if got <= 0 || got > 50*time.Millisecond {
		t.Fatalf("effective timeout = %s, want within parent deadline", got)
	}
}

func TestProviderTimeoutDoesNotReportRemainingJobDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), maxOrchestrationJobTimeout)
	defer cancel()

	uc := &ChatUseCase{}
	_, err := uc.sendMessageWithTimeout(ctx, providerTimeoutAIService{}, []map[string]string{
		{"role": "user", "content": "research"},
	}, nil, maxOrchestrationJobTimeout, &aiCallAuditContext{Label: "Researcher direct task"})
	if err == nil {
		t.Fatal("expected timeout error")
	}
	message := err.Error()
	if !strings.Contains(message, "provider request timed out before orchestration deadline") {
		t.Fatalf("error = %q, want provider timeout classification", message)
	}
	if strings.Contains(message, "6h") || strings.Contains(message, "5h") {
		t.Fatalf("provider timeout reported remaining job deadline: %q", message)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("provider timeout should not masquerade as orchestration deadline: %v", err)
	}
}

func TestNestedPlanningIsOptInForSpecialists(t *testing.T) {
	config := agentConfig(entity.Agent{Role: "researcher", DelegationPolicy: "auto"})
	researcher := entity.Agent{ID: "researcher", Name: "Researcher", Role: "researcher", DelegationPolicy: "auto"}
	helper := []entity.Agent{{ID: "coder", Name: "Coder", Role: "coder"}}

	if shouldAttemptNestedPlanning(researcher, orchestrationTask{Purpose: "Research", Prompt: "Find facts"}, helper, 1, config) {
		t.Fatal("auto specialist attempted nested planning for a normal direct task")
	}
	if !shouldAttemptNestedPlanning(researcher, orchestrationTask{Purpose: "Research", Prompt: "Find facts and call another agent if needed"}, helper, 1, config) {
		t.Fatal("specialist did not attempt nested planning when task explicitly requested it")
	}
	alwaysConfig := agentConfig(entity.Agent{Role: "researcher", DelegationPolicy: "always"})
	if !shouldAttemptNestedPlanning(entity.Agent{Role: "researcher", DelegationPolicy: "always"}, orchestrationTask{Purpose: "Research", Prompt: "Find facts"}, helper, 1, alwaysConfig) {
		t.Fatal("always delegation policy should attempt nested planning")
	}
	hubConfig := agentConfig(entity.Agent{Role: "orchestrator", DelegationPolicy: "auto"})
	if !shouldAttemptNestedPlanning(entity.Agent{Role: "orchestrator", Name: "Hub", DelegationPolicy: "auto"}, orchestrationTask{Purpose: "Plan", Prompt: "Coordinate work"}, helper, 1, hubConfig) {
		t.Fatal("orchestrator should attempt nested planning")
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

func TestFormatBlackboardSnapshotKeepsLargeResearchOutput(t *testing.T) {
	research := strings.Repeat("scientist row; ", 900) + "rank 100 complete"
	got := formatBlackboardSnapshot([]blackboardEntry{
		{
			AgentName: "Researcher",
			Role:      "researcher",
			Label:     "research_notes",
			Content:   research,
			Status:    "done",
		},
	})

	if !strings.Contains(got, "rank 100 complete") {
		t.Fatalf("blackboard snapshot was truncated too aggressively, length=%d", len(got))
	}
}

func TestFormatHandoffDetailIncludesSharedWorkspace(t *testing.T) {
	got := formatHandoffDetail("make a page", orchestrationTask{
		Purpose: "build page",
		Prompt:  "use research results",
	}, "- Researcher / research_notes [done]:\nrank 100 complete")

	for _, want := range []string{"Original user request:", "Shared workspace:", "rank 100 complete", "Delegated purpose:", "Task:"} {
		if !strings.Contains(got, want) {
			t.Fatalf("handoff detail missing %q:\n%s", want, got)
		}
	}
}

func TestDirectAgentMessagesIncludeRuntimeBrief(t *testing.T) {
	agent := entity.Agent{ID: "coder-1", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_page", Purpose: "Build page", Prompt: "Use research data"}

	got := joinMessageContent(directAgentMessages(agent, "Hub", 2, 1, "call-1", "root", "make a page", task, "research data", "Artifact transfer test instruction."))
	for _, want := range []string{
		"Hermes orchestration runtime:",
		`agent "Coder"`,
		`role "coder"`,
		`id "coder-1"`,
		`Caller/upstream node: "Hub"`,
		"Reply by returning this API response",
		"Output contract:",
		"Current task id: build_page",
		"artifact download_url",
		"local path alone is not transferable",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("direct prompt missing %q:\n%s", want, got)
		}
	}
}

func TestArtifactTransferInstructionDefinesFileBus(t *testing.T) {
	uc := &ChatUseCase{artifactUseCase: NewArtifactUseCase(nil, nil, "http://backend.test")}

	got := uc.artifactTransferInstruction("conv-1", "call-1", 2)
	for _, want := range []string{
		"Artifact bus",
		"http://backend.test/api/artifacts",
		"Use exactly this upload_url",
		"authorize uploading generated deliverables",
		"Do not replace it with the Hermes gateway URL",
		"artifact_strategy",
		"zip_upload",
		`conversation_id="conv-1"`,
		`call_id="call-1"`,
		"download_url",
		"local path is only useful after you upload it",
		"content_base64",
		"Do not include node_modules",
		"Do not package ordinary research summaries",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("artifact transfer instruction missing %q:\n%s", want, got)
		}
	}
}

func TestDirectAgentTaskContractIncludesExactUploadURL(t *testing.T) {
	uc := &ChatUseCase{artifactUseCase: NewArtifactUseCase(nil, nil, "http://backend.test")}
	agent := entity.Agent{ID: "coder-1", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_project", Purpose: "Build project", Prompt: "Create project.zip and upload it"}
	instruction := uc.artifactTransferInstruction("conv-1", "call-1", 2)

	got := joinMessageContent(directAgentMessages(agent, "Hub", 2, 1, "call-1", "root", "build project", task, "workspace", instruction))
	for _, want := range []string{
		`"artifact_bus"`,
		`"upload_url": "http://backend.test/api/artifacts"`,
		`"must_use_exact_upload_url": true`,
		`"authorization"`,
		`"filesystem_safety"`,
		`"conversation_id": "conv-1"`,
		"Artifact upload URL (source of truth; do not guess another URL): http://backend.test/api/artifacts",
		"scanned ports such as 3000-3009 or 8642-8645",
		"fresh temporary/new directory",
		"zip exactly one top-level project directory",
		"node_modules",
		"package-lock.json",
		"content_base64",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("direct task contract missing %q:\n%s", want, got)
		}
	}
}

func TestResearchSummaryPromptDiscouragesZipArtifacts(t *testing.T) {
	uc := &ChatUseCase{artifactUseCase: NewArtifactUseCase(nil, nil, "http://backend.test")}
	agent := entity.Agent{ID: "researcher-1", Name: "Researcher", Role: "researcher"}
	task := orchestrationTask{
		ID:      "research_news",
		Purpose: "Find latest vulnerability news and summarize in Thai",
		Prompt:  "Search sources and return a concise Thai summary with links and dates.",
	}

	got := joinMessageContent(directAgentMessages(agent, "Hub", 1, 1, "call-1", "root", "หาข่าวล่าสุดเกี่ยวกับช่องโหว่ แล้วสรุปภาษาไทย", task, "Empty.", uc.artifactTransferInstruction("conv-1", "call-1", 1)))
	for _, want := range []string{
		"artifact_strategy\":\"none|inline_content|multi_file_inline|zip_upload|binary_upload",
		"Do not package ordinary research summaries",
		"zip_upload only for generated projects",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("research prompt missing %q:\n%s", want, got)
		}
	}
}

func TestDropRedundantArtifactContractResearchTasks(t *testing.T) {
	tasks := []orchestrationTask{
		{ID: "research_api", AgentID: "researcher", Purpose: "Determine how to upload project.zip to /api/artifacts and obtain download_url", Prompt: "Find the correct artifact upload endpoint/contract for /api/artifacts."},
		{ID: "build_project", AgentID: "coder", Purpose: "Scaffold Go + Angular project, zip, upload, return download_url", Prompt: "Create project.zip and upload through /api/artifacts.", DependsOn: []string{"research_api"}},
	}

	got := dropRedundantArtifactContractResearchTasks(tasks)
	if len(got) != 1 {
		t.Fatalf("got %d tasks, want only build task: %#v", len(got), got)
	}
	if got[0].ID != "build_project" {
		t.Fatalf("remaining task = %q, want build_project", got[0].ID)
	}
	if len(got[0].DependsOn) != 0 {
		t.Fatalf("dependencies = %#v, want removed redundant upload-contract dependency", got[0].DependsOn)
	}
}

func TestExpectedOutputContractRequestsZipForProjectTasks(t *testing.T) {
	agent := entity.Agent{ID: "coder-1", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_project", Purpose: "Build a Golang + Angular project", Prompt: "Create a full-stack project with backend and frontend folders"}

	got := expectedOutputContract(agent, task)
	if got["artifact_strategy"] != "zip_upload" {
		t.Fatalf("artifact_strategy = %#v, want zip_upload", got["artifact_strategy"])
	}
	policy, _ := got["artifact_policy"].(string)
	if !strings.Contains(policy, "zip") || !strings.Contains(policy, "download_url") {
		t.Fatalf("artifact_policy missing zip/download_url guidance: %#v", got["artifact_policy"])
	}
	if !strings.Contains(policy, "exactly one top-level project directory") || !strings.Contains(policy, "unrelated sibling folders/files") || !strings.Contains(policy, "node_modules") || !strings.Contains(policy, "package-lock.json") {
		t.Fatalf("artifact_policy missing clean archive guidance: %#v", got["artifact_policy"])
	}
}

func TestNaturalArtifactIntentInfersProjectZipFromUserLanguage(t *testing.T) {
	plan := detectArtifactDeliveryPlan("สร้างโปรเจกต์ Go + Angular แบบ hello world ให้หน่อย")
	if !plan.WantsArtifact {
		t.Fatalf("WantsArtifact = false, want true")
	}
	if plan.Strategy != "zip_upload" || plan.Kind != "project_bundle" {
		t.Fatalf("plan = %#v, want project zip upload", plan)
	}
	if len(plan.DefaultFiles) == 0 || plan.DefaultFiles[0] != "project.zip" {
		t.Fatalf("DefaultFiles = %#v, want project.zip", plan.DefaultFiles)
	}
}

func TestNaturalArtifactIntentInfersStaticWebFiles(t *testing.T) {
	plan := detectArtifactDeliveryPlan("ทำเว็บ hello แบบแยกไฟล์ html css js")
	if !plan.WantsArtifact {
		t.Fatalf("WantsArtifact = false, want true")
	}
	if plan.Strategy != "multi_file_inline" || plan.Kind != "static_web_files" {
		t.Fatalf("plan = %#v, want multi-file static web artifacts", plan)
	}
}

func TestNaturalArtifactIntentDoesNotTreatGoBackendComparisonAsProject(t *testing.T) {
	plan := detectArtifactDeliveryPlan("compare Go and Rust for backend service, then summarize as comparison.md")
	if !plan.WantsArtifact {
		t.Fatalf("WantsArtifact = false, want markdown report artifact")
	}
	if plan.Strategy != "inline_content" || plan.Kind != "report_file" {
		t.Fatalf("plan = %#v, want inline markdown report, not project zip", plan)
	}
}

func TestArtifactDeliveryContractSkipsResearchOnlyBranches(t *testing.T) {
	userRequest := "compare Go and Rust, then summarize everything as comparison.md"
	researchTask := orchestrationTask{
		ID:      "research_rust",
		Purpose: "Gather balanced pros and cons of Rust for backend services",
		Prompt:  "You are helping create a final comparison.md. Only gather Rust pros/cons for downstream synthesis.",
	}
	if got := artifactDeliveryContract(userRequest, researchTask); got != nil {
		t.Fatalf("research-only task got deliverable contract: %#v", got)
	}

	writerTask := orchestrationTask{
		ID:      "write_comparison",
		Purpose: "Create final comparison.md file",
		Prompt:  "Merge upstream Go and Rust notes and return comparison.md as artifacts[].content.",
	}
	got := artifactDeliveryContract(userRequest, writerTask)
	if got == nil {
		t.Fatal("final writer task did not get deliverable contract")
	}
	if got["preferred_strategy"] != "inline_content" {
		t.Fatalf("preferred_strategy = %#v, want inline_content", got["preferred_strategy"])
	}
}

func TestFinalSynthesisArtifactGuidanceRequiresArtifactContent(t *testing.T) {
	got := formatFinalSynthesisArtifactGuidance("summarize everything as comparison.md")
	for _, want := range []string{
		"Final synthesis artifact contract",
		"artifacts[].content",
		"Do not merely say",
		"comparison.md",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("final synthesis artifact guidance missing %q:\n%s", want, got)
		}
	}
}

func TestRetrievalFailureIsNotConvertedToReportArtifact(t *testing.T) {
	answer := "ไม่สามารถดึงข้อมูลช่องโหว่ล่าสุดได้เนื่องจากการเรียกใช้งานตัวแทนวิจัยหมดเวลา (timeout)"

	got := enrichArtifactOutput(answer, "สรุปเป็น report.md")
	if strings.Contains(got, `"artifacts"`) {
		t.Fatalf("retrieval failure was converted to artifact envelope:\n%s", got)
	}
	if providerFailureFromOutput(got) == nil {
		t.Fatalf("retrieval failure was not classified as provider/output failure:\n%s", got)
	}
}

func TestFailureArtifactContentIsNotUsableDeliverable(t *testing.T) {
	content := `{"artifacts":[{"path":"report.md","type":"markdown","content":"# Report\n\nไม่สามารถดึงข้อมูลล่าสุดได้เนื่องจาก timeout"}]}`
	request := "หาข่าวล่าสุดแล้วสรุปเป็น report.md"

	if finalArtifactAnswerHasInlineArtifact(content, request) {
		t.Fatal("failure artifact content was accepted as final inline artifact")
	}
	if shouldFinishWithArtifactResults(request, []specialistResult{{Status: "done", Content: content}}) {
		t.Fatal("failure artifact content satisfied deterministic artifact delivery")
	}
}

func TestBase64MarkdownReportContentIsShownAsPrimaryDelivery(t *testing.T) {
	report := "# รายงานช่องโหว่\n\n- Windows: อัปเดตแพตช์ล่าสุด\n- Linux: อัปเดต kernel\n- macOS: อัปเดตระบบ"
	encoded := base64.StdEncoding.EncodeToString([]byte(report))
	content := `{"status":"done","artifact_strategy":"inline_content","artifacts":[{"path":"vulnerability_report.md","type":"md","mime_type":"text/markdown","content_base64":"` + encoded + `"}]}`
	request := "หาข่าวล่าสุดที่เกี่ยวกับช่องโหว่ของระบบปฏิบัติการ microsoft, Linux, mac os พร้อมบอกวิธีการแก้ไข สรุปภาษาไทย"

	answer := fallbackFinalAnswer(request, []specialistResult{{
		AgentName: "Researcher",
		Role:      "researcher",
		Purpose:   "Gather latest vulnerability news",
		Content:   content,
		Status:    "done",
	}}, nil)

	for _, want := range []string{"Generated file contents", "```markdown", "# รายงานช่องโหว่", "อัปเดต kernel"} {
		if !strings.Contains(answer, want) {
			t.Fatalf("answer missing %q:\n%s", want, answer)
		}
	}
	for _, unwanted := range []string{"Debug / root-cause result", "Analysis result", "Team results"} {
		if strings.Contains(answer, unwanted) {
			t.Fatalf("answer contains unwanted metadata section %q:\n%s", unwanted, answer)
		}
	}
}

func TestSecurityNewsRequestDoesNotBecomeDebugIntent(t *testing.T) {
	intent := detectDeliveryIntent("หาข่าวล่าสุดที่เกี่ยวกับช่องโหว่ พร้อมบอกวิธีการแก้ไขช่องโหว่นั้น")
	if intent.Debug {
		t.Fatal("security news request was classified as debug intent")
	}
	if !intent.Artifact {
		t.Fatal("security news request should allow inline report delivery")
	}
}

func TestDirectAgentTaskContractIncludesNaturalDeliverableIntent(t *testing.T) {
	uc := &ChatUseCase{artifactUseCase: NewArtifactUseCase(nil, nil, "http://backend.test")}
	agent := entity.Agent{ID: "coder-1", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_project", Purpose: "Build requested app", Prompt: "Create the requested deliverable"}
	instruction := uc.artifactTransferInstruction("conv-1", "call-1", 2)

	got := joinMessageContent(directAgentMessages(agent, "Hub", 2, 1, "call-1", "root", "สร้างโปรเจกต์ Go + Angular แบบ hello world ให้หน่อย", task, "workspace", instruction))
	for _, want := range []string{
		`"deliverable_intent"`,
		`"user_language_policy"`,
		`"preferred_strategy": "zip_upload"`,
		`"suggested_filenames"`,
		"project.zip",
		"Never require the user to mention artifacts",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("direct task contract missing %q:\n%s", want, got)
		}
	}
}

func TestProjectBundleQualityRejectsDirtyArchiveManifest(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_project", Purpose: "Build a Go + Angular project", Prompt: "Create project.zip and upload it"}
	content := `{
		"status": "done",
		"summary": "uploaded",
		"artifact_strategy": "zip_upload",
		"tree_overview": ["backend/", "frontend/", "go-angular-hello/", "project/", "README.md"],
		"artifacts": [{
			"path": "project.zip",
			"type": "zip",
			"download_url": "https://backend.test/api/artifacts/49c20440-718a-4c4d-9bb0-892a50de3b3f/download"
		}]
	}`

	assessment := assessAgentOutput(agent, task, content)
	if assessment.Status != "error" {
		t.Fatalf("assessment status = %q, want error for dirty archive", assessment.Status)
	}
	if !strings.Contains(strings.Join(assessment.Errors, "\n"), "multiple top-level entries") {
		t.Fatalf("assessment errors = %#v, want clean archive error", assessment.Errors)
	}
}

func TestProjectBundleQualityRejectsDependencyArtifacts(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_project", Purpose: "Build a Go + Angular project", Prompt: "Create project.zip and upload it"}
	content := `{
		"status": "done",
		"summary": "uploaded",
		"artifact_strategy": "zip_upload",
		"tree_overview": [
			"go-angular-hello/",
			"go-angular-hello/frontend/package.json",
			"go-angular-hello/frontend/node_modules/@angular/core/package.json"
		],
		"artifacts": [{
			"path": "project.zip",
			"type": "zip",
			"download_url": "https://backend.test/api/artifacts/49c20440-718a-4c4d-9bb0-892a50de3b3f/download"
		}]
	}`

	assessment := assessAgentOutput(agent, task, content)
	if assessment.Status != "error" {
		t.Fatalf("assessment status = %q, want error for dependency artifacts", assessment.Status)
	}
	if !strings.Contains(strings.Join(assessment.Errors, "\n"), "node_modules") {
		t.Fatalf("assessment errors = %#v, want dependency artifact error", assessment.Errors)
	}
}

func TestProjectBundleQualityAcceptsSingleRootArchiveManifest(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build_project", Purpose: "Build a Go + Angular project", Prompt: "Create project.zip and upload it"}
	content := `{
		"status": "done",
		"summary": "uploaded",
		"artifact_strategy": "zip_upload",
		"tree_overview": ["go-angular-hello/", "go-angular-hello/backend/main.go", "go-angular-hello/frontend/package.json", "go-angular-hello/README.md"],
		"artifacts": [{
			"path": "project.zip",
			"type": "zip",
			"download_url": "https://backend.test/api/artifacts/49c20440-718a-4c4d-9bb0-892a50de3b3f/download"
		}]
	}`

	assessment := assessAgentOutput(agent, task, content)
	if assessment.Status != "done" || len(assessment.Errors) != 0 || len(assessment.Warnings) != 0 {
		t.Fatalf("assessment = %#v, want clean done result", assessment)
	}
}

func TestProjectBundleQualityDoesNotFlagSingleHTMLFile(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{
		ID:      "create_hello_html",
		Purpose: "Generate a simple hello.html file content as a usable deliverable",
		Prompt:  `Create a single self-contained HTML file named "hello.html". Do not create/upload zip or project.`,
	}
	content := `{"artifacts":[{"filename":"hello.html","content":"<!doctype html>\n<html><body><h1>Hello</h1></body></html>"}]}`

	if taskWantsProjectBundle(agent, task) {
		t.Fatal("single hello.html task was classified as project bundle")
	}
	assessment := assessAgentOutput(agent, task, content)
	if assessment.Status != "done" || len(assessment.Errors) != 0 || len(assessment.Warnings) != 0 {
		t.Fatalf("assessment = %#v, want done without project zip warning", assessment)
	}
}

func TestProjectBundleQualityDoesNotTreatZipWordAloneAsProject(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{
		ID:      "create_archive",
		Purpose: "Create archive.zip from the provided notes",
		Prompt:  "Return a generated zip file artifact, not a source project.",
	}

	if taskWantsProjectBundle(agent, task) {
		t.Fatal("generic zip artifact was classified as project bundle")
	}
}

func TestCodeArtifactQualityDoesNotFlagResearchOnlyCoderTask(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{
		ID:      "research_rust",
		Purpose: "Gather balanced pros and cons of Rust for backend services",
		Prompt:  "You are helping create a final comparison.md. Only gather Rust pros/cons for downstream synthesis.",
	}
	content := `{"status":"done","summary":"Prepared Rust notes.","artifact_strategy":"none","data":{"rust_section_markdown":"## Rust\n\nPros\n- Fast.\n\nCons\n- Steep learning curve."},"artifacts":[]}`

	if taskWantsCodeArtifacts(agent, task) {
		t.Fatal("research-only coder task was classified as a code artifact task")
	}
	assessment := assessAgentOutput(agent, task, content)
	if assessment.Status != "done" || len(assessment.Warnings) != 0 || len(assessment.Errors) != 0 {
		t.Fatalf("assessment = %#v, want done without code artifact warning", assessment)
	}
}

func TestAgentCallPlanMessagesIncludeRoutingContract(t *testing.T) {
	agent := entity.Agent{ID: "researcher-1", Name: "Researcher", Role: "researcher"}
	helper := entity.Agent{ID: "coder-1", Name: "Coder", Role: "coder", Capabilities: "code"}
	task := orchestrationTask{ID: "research", Purpose: "Collect data", Prompt: "Find facts"}

	got := joinMessageContent(agentCallPlanMessages(agent, []entity.Agent{helper}, "Hub", 1, 1, "call-r", "root", "make a report", task, "workspace", 2))
	for _, want := range []string{
		"Planning contract:",
		"backend will parse your JSON",
		"you do not directly contact other servers",
		"Return strict JSON only",
		"In each helper prompt, state the expected output format",
		`"agent_id": "agent id from catalog"`,
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("planning prompt missing %q:\n%s", want, got)
		}
	}
}

func TestChildSynthesisMessagesIncludeRuntimeBrief(t *testing.T) {
	agent := entity.Agent{ID: "reviewer-1", Name: "Reviewer", Role: "reviewer"}
	task := orchestrationTask{ID: "review", Purpose: "Review result", Prompt: "Check quality"}
	results := []specialistResult{{AgentName: "Coder", Role: "coder", Content: "code result", Status: "done"}}

	got := joinMessageContent(childSynthesisMessages(agent, "Hub", 1, 1, "call-review", "root", "make a page", task, "draft", results, "workspace", "Artifact transfer test instruction."))
	for _, want := range []string{
		"Hermes orchestration runtime:",
		"Synthesis contract:",
		"Helper outputs below are real returned results",
		"Return only your final specialist result",
		"code result",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("synthesis prompt missing %q:\n%s", want, got)
		}
	}
}

func TestHubPlannerPromptForbidsSpecialistToolWork(t *testing.T) {
	uc, _, _, _, _ := newOrchestrationTestHarness(t, "")
	var captured string
	server := newHermesTestServer(func(input string) string {
		captured = input
		return `{"tasks":[]}`
	})
	defer server.Close()

	hubService := adapterRepo.NewHermesRepository(server.URL, "", "test")
	hub := &entity.Agent{ID: "hub", Name: "Hub", Role: "orchestrator"}
	delegates := []entity.Agent{{ID: "researcher", Name: "Researcher", Role: "researcher", Capabilities: "research"}}
	_, _, err := uc.buildOrchestrationPlan(context.Background(), hubService, hub, delegates, "research the page", []map[string]string{{"role": "user", "content": "research the page"}}, nil, 1, orchestrationModeAuto, "conv-hub-prompt", nil, "root", "Hub", agentCallTimeout)
	if err != nil {
		t.Fatalf("build plan: %v", err)
	}

	for _, want := range []string{
		"During planning, do not browse, scrape, run terminal/code tools",
		"Delegate research, coding, review, data extraction, and file generation to specialist agents",
		"Do not use external tools while planning",
		"Do not research, scrape, code, or inspect websites yourself",
		"backend already supplies the artifact upload contract",
		"Do not create a separate research task whose only purpose is to discover /api/artifacts",
		"Users are not expected to know artifact protocol words",
		"Natural deliverable guidance",
		"final writer/packager task",
		"plan exactly one final deliverable task",
	} {
		if !strings.Contains(captured, want) {
			t.Fatalf("hub planner prompt missing %q:\n%s", want, captured)
		}
	}
}

func TestProfileMessagesEstimatesPayloadSize(t *testing.T) {
	got := profileMessages([]map[string]string{
		{"role": "system", "content": "abcd"},
		{"role": "user", "content": "abcdefgh"},
	})
	if got.MessageCount != 2 {
		t.Fatalf("MessageCount = %d, want 2", got.MessageCount)
	}
	if got.CharCount == 0 || got.TokenEstimate == 0 {
		t.Fatalf("profile did not estimate payload size: %#v", got)
	}
}

func TestEmitAIRequestEventIncludesPayloadProfile(t *testing.T) {
	uc, _, _, _, _ := newOrchestrationTestHarness(t, "")
	var captured monitorEvent
	emit := func(eventType string, payload any) error {
		if eventType == "hermes.orchestration.event" {
			if event, ok := payload.(monitorEvent); ok && event.Kind == "request" {
				captured = event
			}
		}
		return nil
	}

	uc.emitAIRequestEvent(emit, &planningFallbackAIService{}, []map[string]string{
		{"role": "system", "content": "runtime"},
		{"role": "user", "content": strings.Repeat("payload ", 20)},
	}, &aiCallAuditContext{
		ConversationID: "conv-token-estimate",
		Round:          1,
		CallID:         "call-token-estimate",
		FromAgent:      "Hub",
		ToAgent:        "Coder",
		Label:          "Coder direct task",
		Attempt:        1,
	}, false)

	if captured.ID == "" {
		t.Fatal("request event was not emitted")
	}
	if !strings.Contains(captured.Detail, "payload_profile") || !strings.Contains(captured.Detail, "estimated_input_tokens") {
		t.Fatalf("request detail missing payload profile:\n%s", captured.Detail)
	}
}

func TestLargePayloadWarningIsEmitted(t *testing.T) {
	uc, _, _, _, _ := newOrchestrationTestHarness(t, "")
	var captured monitorEvent
	emit := func(eventType string, payload any) error {
		if eventType == "hermes.orchestration.event" {
			if event, ok := payload.(monitorEvent); ok && event.Kind == "context" && event.Status == "warning" {
				captured = event
			}
		}
		return nil
	}

	uc.emitLargePayloadWarning(emit, &aiCallAuditContext{
		ConversationID: "conv-warning",
		Round:          1,
		CallID:         "call-warning",
		FromAgent:      "Hub",
		ToAgent:        "Coder",
		Label:          "Coder direct task",
	}, messagePayloadProfile{
		MessageCount:  2,
		CharCount:     140000,
		TokenEstimate: largeAgentPayloadWarnTokens + 1,
	}, 90*time.Second)

	if captured.ID == "" {
		t.Fatal("large payload warning was not emitted")
	}
	for _, want := range []string{"Large AI request payload", "Estimated input size", "request is still sent with the full current workspace context"} {
		if !strings.Contains(captured.Label+captured.Detail, want) {
			t.Fatalf("warning missing %q:\n%+v", want, captured)
		}
	}
}

func TestProviderErrorOutputIsTreatedAsError(t *testing.T) {
	uc, _, _, _, _ := newOrchestrationTestHarness(t, "")
	aiService := &recordingAIService{reply: "API call failed after 3 retries: HTTP 429: The usage limit has been reached"}
	var captured monitorEvent
	emit := func(eventType string, payload any) error {
		if eventType == "hermes.orchestration.event" {
			if event, ok := payload.(monitorEvent); ok && event.Kind == "response" {
				captured = event
			}
		}
		return nil
	}

	_, err := uc.sendAgentMessageWithRetryTimeout(context.Background(), aiService, []map[string]string{{"role": "user", "content": "build"}}, emit, "Coder direct task", time.Second, aiCallAuditContext{
		ConversationID: "conv-provider-error",
		Round:          1,
		CallID:         "call-provider-error",
		FromAgent:      "Hub",
		ToAgent:        "Coder",
		Label:          "Coder direct task",
	})
	if err == nil {
		t.Fatal("provider error text was treated as success")
	}
	if !isProviderOutputFailure(err) {
		t.Fatalf("err = %T %v, want provider output failure", err, err)
	}
	if aiService.calls != 1 {
		t.Fatalf("calls = %d, want no backend retry for provider-generated failure", aiService.calls)
	}
	if captured.Status != "error" || !strings.Contains(captured.Detail, "HTTP 429") {
		t.Fatalf("response event = %+v, want error event with provider output", captured)
	}
}

func TestFallbackFinalAnswerUsesSuccessfulSpecialistResults(t *testing.T) {
	answer := fallbackFinalAnswer("build a landing page", []specialistResult{
		{AgentName: "Researcher", Role: "researcher", Purpose: "find data", Content: "20 complete records", Status: "done", Score: 0.9},
		{AgentName: "Coder", Role: "coder", Purpose: "create files", Content: "Created file: /tmp/index.html", Status: "done", Score: 0.8},
		{AgentName: "Reviewer", Role: "reviewer", Purpose: "review", Content: "API call failed after 3 retries: HTTP 429: The usage limit has been reached", Status: "error"},
	}, errors.New("agent call timed out after 1m30s"))

	if !strings.Contains(answer, "20 complete records") || !strings.Contains(answer, "/tmp/index.html") {
		t.Fatalf("fallback answer missing successful results:\n%s", answer)
	}
	if !strings.Contains(answer, "Outstanding issues") || !strings.Contains(answer, "HTTP 429") {
		t.Fatalf("fallback answer missing failed-result summary:\n%s", answer)
	}
}

func TestNormalizeAgentOutputReadsEnvelopeAndArtifacts(t *testing.T) {
	output := normalizeAgentOutput(`{
		"status": "partial",
		"summary": "built most files",
		"artifacts": [
			{"path": "/tmp/index.html", "type": "html", "purpose": "page", "content": "<html></html>"}
		],
		"warnings": ["missing screenshot"],
		"next_steps": ["open the page"]
	}`)

	if output.Status != "partial" || output.Summary != "built most files" {
		t.Fatalf("normalized status/summary = %#v", output)
	}
	if len(output.Artifacts) != 1 || output.Artifacts[0].Path != "/tmp/index.html" || !output.HasFileBodies {
		t.Fatalf("artifacts = %#v, want content-bearing artifact", output.Artifacts)
	}
	if len(output.Warnings) != 1 || len(output.NextSteps) != 1 {
		t.Fatalf("warnings/next steps not parsed: %#v", output)
	}
}

func TestNormalizeAgentOutputTreatsFilenameHTMLAsArtifactContent(t *testing.T) {
	output := normalizeAgentOutput(`{
		"filename": "scientists_landing.html",
		"html": "<!doctype html><html lang='th'><body>hello</body></html>",
		"notes": "single file page"
	}`)

	if len(output.Artifacts) != 1 {
		t.Fatalf("artifacts = %#v, want one artifact", output.Artifacts)
	}
	artifact := output.Artifacts[0]
	if artifact.Path != "scientists_landing.html" || artifact.Type != "html" || !strings.Contains(artifact.Content, "<!doctype html>") {
		t.Fatalf("artifact = %#v, want filename/html artifact with content", artifact)
	}
	if !output.HasFileBodies {
		t.Fatalf("HasFileBodies = false, want true")
	}

	agent := entity.Agent{Name: "Coder", Role: "coder"}
	task := orchestrationTask{Purpose: "Build landing page", Prompt: "Create an html file"}
	assessment := assessAgentOutput(agent, task, `{"filename":"scientists_landing.html","html":"<!doctype html><html></html>"}`)
	if assessment.Status != "done" {
		t.Fatalf("status = %q warnings=%#v, want done", assessment.Status, assessment.Warnings)
	}
}

func TestNormalizeAgentOutputExtractsFencedCodeArtifact(t *testing.T) {
	output := normalizeAgentOutput("Created file `index.html`:\n\n```html\n<!doctype html><html><body>hello</body></html>\n```")

	if len(output.Artifacts) != 1 {
		t.Fatalf("artifacts = %#v, want one fenced artifact", output.Artifacts)
	}
	artifact := output.Artifacts[0]
	if artifact.Path != "index.html" || artifact.Type != "html" || !strings.Contains(artifact.Content, "<!doctype html>") {
		t.Fatalf("artifact = %#v, want html code fence as index.html", artifact)
	}
	if !output.HasFileBodies {
		t.Fatalf("HasFileBodies = false, want true")
	}
}

func TestFallbackFinalAnswerIncludesRequestedArtifactContent(t *testing.T) {
	answer := fallbackFinalAnswer("ทำ landing page html ให้หน่อย", []specialistResult{
		{
			AgentName: "Coder",
			Role:      "coder",
			Purpose:   "create page",
			Content:   `{"filename":"scientists_landing.html","html":"<!doctype html><html lang='th'><body>hello</body></html>"}`,
			Status:    "done",
		},
	}, errors.New("agent call timed out after 1m30s"))

	if !strings.Contains(answer, "Generated file contents") || !strings.Contains(answer, "```html") || !strings.Contains(answer, "<!doctype html>") {
		t.Fatalf("fallback answer missing requested artifact content:\n%s", answer)
	}
}

func TestFallbackFinalAnswerIncludesStructuredDataForResearchIntent(t *testing.T) {
	answer := fallbackFinalAnswer("research top scientists and return data", []specialistResult{
		{
			AgentName: "Researcher",
			Role:      "researcher",
			Purpose:   "collect scientist data",
			Content:   `{"scientists":[{"name":"Ada Lovelace","field":"Computer programming","source_url":"https://example.test/ada"},{"name":"Alan Turing","field":"Computer science","source_url":"https://example.test/turing"}]}`,
			Status:    "done",
		},
	}, nil)

	if !strings.Contains(answer, "Structured data returned") || !strings.Contains(answer, "```json") || !strings.Contains(answer, "Ada Lovelace") {
		t.Fatalf("research delivery missing structured data:\n%s", answer)
	}
}

func TestFallbackFinalAnswerIncludesReviewDeliveryForReviewIntent(t *testing.T) {
	answer := fallbackFinalAnswer("review this implementation and list issues", []specialistResult{
		{
			AgentName: "Reviewer",
			Role:      "reviewer",
			Purpose:   "review implementation",
			Content:   "Verdict: pass with warnings.\nIssue: missing edge-case test.\nFix: add retry-path coverage.",
			Status:    "done",
		},
	}, nil)

	if !strings.Contains(answer, "Review / QA result") || !strings.Contains(answer, "missing edge-case test") {
		t.Fatalf("review delivery missing reviewer result:\n%s", answer)
	}
}

func TestAppendIntentAwareDeliveryAddsDataToSynthesisAnswer(t *testing.T) {
	answer := appendIntentAwareDelivery("Here is the summary.", "find data about scientists", []specialistResult{
		{
			AgentName: "Researcher",
			Role:      "researcher",
			Purpose:   "collect data",
			Content:   `{"records":[{"name":"Grace Hopper","field":"Computer science"}]}`,
			Status:    "done",
		},
	})

	if !strings.Contains(answer, "Here is the summary.") || !strings.Contains(answer, "Structured data returned") || !strings.Contains(answer, "Grace Hopper") {
		t.Fatalf("intent-aware append missing data delivery:\n%s", answer)
	}
}

func TestQualityGateMarksCodePathOnlyResultPartial(t *testing.T) {
	agent := entity.Agent{Name: "Coder", Role: "coder"}
	task := orchestrationTask{Purpose: "Build landing page", Prompt: "Create HTML CSS JS files"}
	assessment := assessAgentOutput(agent, task, `{
		"files": [
			{"path": "/tmp/index.html", "purpose": "page"}
		],
		"summary": "created files"
	}`)

	if assessment.Status != "partial" {
		t.Fatalf("status = %q, want partial; assessment=%#v", assessment.Status, assessment)
	}
	if !containsAll(strings.Join(assessment.Warnings, "\n"), "without file contents", "remote agent filesystem") {
		t.Fatalf("warnings = %#v, want remote filesystem/file content warning", assessment.Warnings)
	}
}

func TestRecordBlackboardEntryPersistsArtifacts(t *testing.T) {
	uc, convRepo, _, taskRepo, _ := newOrchestrationTestHarness(t, "")
	now := time.Now()
	convID := "conv-artifacts"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, Title: "artifacts", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-artifacts"}

	uc.recordBlackboardEntry(convID, nil, runtime, 1, "call-artifact", "Coder", "coder", "coder_build", "Build page", `{
		"status": "done",
		"summary": "built page",
		"artifacts": [
			{"path": "/tmp/index.html", "type": "html", "purpose": "page", "content": "<html></html>"}
		]
	}`, "done")

	tasks, err := taskRepo.GetTasksByConversationID(convID)
	if err != nil {
		t.Fatalf("get tasks: %v", err)
	}
	var blackboardCount, artifactCount int
	var artifact entity.Task
	for _, task := range tasks {
		switch task.Kind {
		case "blackboard":
			blackboardCount++
		case "artifact":
			artifactCount++
			artifact = task
		}
	}
	if blackboardCount != 1 || artifactCount != 1 {
		t.Fatalf("blackboard/artifact counts = %d/%d, want 1/1; tasks=%#v", blackboardCount, artifactCount, tasks)
	}
	if artifact.Label != "/tmp/index.html" || !strings.Contains(artifact.Detail, "<html>") {
		t.Fatalf("artifact task = %#v, want file content and path label", artifact)
	}
	if !strings.Contains(artifact.Metadata, `"job_id":"job-artifacts"`) {
		t.Fatalf("artifact metadata missing job id: %s", artifact.Metadata)
	}
}

func TestRecordBlackboardEntryStoresArtifactFileWhenConfigured(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&entity.Conversation{}, &entity.Message{}, &entity.Agent{}, &entity.Task{}, &entity.Artifact{}, &entity.OrchestrationJob{}, &entity.AgentUsage{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	uc := NewChatUseCase(adapterRepo.NewHermesRepository("", "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	uc.SetArtifactUseCase(NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test"))

	now := time.Now()
	convID := "conv-artifact-store"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, Title: "artifact store", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-artifact-store"}

	uc.recordBlackboardEntry(convID, nil, runtime, 1, "call-store", "Coder", "coder", "coder_build", "Build page", `{
		"status": "done",
		"artifacts": [
			{"path": "index.html", "type": "html", "purpose": "page", "content": "<!doctype html><html><body>stored</body></html>"}
		]
	}`, "done")

	artifacts, err := artifactRepo.GetArtifactsByConversationID(convID)
	if err != nil {
		t.Fatalf("get artifacts: %v", err)
	}
	if len(artifacts) != 1 {
		t.Fatalf("artifact count = %d, want 1", len(artifacts))
	}
	artifact := artifacts[0]
	if artifact.Filename != "index.html" || artifact.ArtifactType != "html" || artifact.SizeBytes == 0 {
		t.Fatalf("artifact metadata = %#v, want stored html file", artifact)
	}
	reader, err := fileStorage.Open(artifact.StoragePath)
	if err != nil {
		t.Fatalf("open artifact: %v", err)
	}
	defer reader.Close()
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	if !strings.Contains(string(content), "stored") {
		t.Fatalf("stored content = %q, want html body", string(content))
	}

	tasks, err := taskRepo.GetTasksByConversationID(convID)
	if err != nil {
		t.Fatalf("get tasks: %v", err)
	}
	foundLinkedTask := false
	for _, task := range tasks {
		if task.Kind != "artifact" {
			continue
		}
		foundLinkedTask = strings.Contains(task.Metadata, artifact.ID) && strings.Contains(task.Metadata, "download_url")
	}
	if !foundLinkedTask {
		t.Fatalf("artifact task did not link stored artifact; tasks=%#v", tasks)
	}
}

func TestAppendStoredArtifactContentsUsesArtifactStoreWhenResultHasOnlyDownload(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&entity.Artifact{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	artifactUC := NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test")
	uc := &ChatUseCase{artifactUseCase: artifactUC}

	created, err := artifactUC.CreateArtifactFromContent(ArtifactCreateInput{
		ConversationID: "conv-stored-content",
		CallID:         "call-coder",
		AgentName:      "Coder",
		Role:           "coder",
		Filename:       "hello.html",
		ArtifactType:   "html",
		Purpose:        "hello page",
		Status:         "done",
	}, "<!doctype html><html><body><h1>Hello Artifact</h1></body></html>")
	if err != nil {
		t.Fatalf("create artifact: %v", err)
	}
	result := specialistResult{
		AgentName: "Coder",
		Role:      "coder",
		CallID:    "call-coder",
		Status:    "done",
		Content: fmt.Sprintf(`{"status":"done","artifacts":[{"id":%q,"path":"hello.html","type":"html","download_url":%q}]}`,
			created.ID,
			artifactUC.DownloadURL(created.ID),
		),
	}

	answer := uc.appendStoredArtifactContents("Delivery summary\n\nGenerated files:\n- hello.html", "conv-stored-content", "สร้างไฟล์ hello.html", []specialistResult{result})

	if !strings.Contains(answer, "Generated file contents") || !strings.Contains(answer, "```html") || !strings.Contains(answer, "Hello Artifact") {
		t.Fatalf("answer missing stored artifact content:\n%s", answer)
	}
}

func TestEnrichArtifactOutputWrapsPlainMarkdownFileAnswer(t *testing.T) {
	answer := "ได้เลย นี่คือเนื้อหาสำหรับไฟล์ comparison.md:\n\n# Go vs Rust for Backend Services\n\n## Go\n- Ship services quickly.\n\n## Rust\n- Optimize latency-sensitive services."
	enriched := enrichArtifactOutput(answer, "สรุปรวม เป็นไฟล์ comparison.md ให้หน่อย")
	if enriched == answer {
		t.Fatal("plain final answer was not enriched into an artifact envelope")
	}
	output := normalizeAgentOutput(enriched)
	if len(output.Artifacts) != 1 {
		t.Fatalf("artifacts = %#v, want one markdown artifact", output.Artifacts)
	}
	artifact := output.Artifacts[0]
	if artifact.Path != "comparison.md" || artifact.Type != "markdown" {
		t.Fatalf("artifact = %#v, want comparison.md markdown", artifact)
	}
	if !strings.HasPrefix(strings.TrimSpace(artifact.Content), "# Go vs Rust") {
		t.Fatalf("artifact content = %q, want markdown body without chat preamble", artifact.Content)
	}
	if strings.Contains(artifact.Content, "ได้เลย") {
		t.Fatalf("artifact content kept chat preamble: %q", artifact.Content)
	}
}

func TestNormalizeAgentOutputExtractsArtifactIDFromDownloadURL(t *testing.T) {
	downloadURL := "https://example.test/api/artifacts/49c20440-718a-4c4d-9bb0-892a50de3b3f/download"
	normalized := normalizeAgentOutput(fmt.Sprintf(`{
		"status": "done",
		"artifacts": [
			{"path": "project.zip", "type": "zip", "download_url": %q}
		]
	}`, downloadURL))

	if len(normalized.Artifacts) != 1 {
		t.Fatalf("artifact count = %d, want 1", len(normalized.Artifacts))
	}
	artifact := normalized.Artifacts[0]
	if artifact.ID != "49c20440-718a-4c4d-9bb0-892a50de3b3f" {
		t.Fatalf("artifact id = %q, want id parsed from download_url", artifact.ID)
	}
	if artifact.DownloadURL != downloadURL {
		t.Fatalf("download_url = %q, want %q", artifact.DownloadURL, downloadURL)
	}
}

func TestNormalizeAgentOutputExtractsLooseUploadedZipFromNotes(t *testing.T) {
	downloadURL := "https://example.test/api/artifacts/ecaae4ff-adc7-436d-9a38-4e03220b68a6/download"
	normalized := normalizeAgentOutput(fmt.Sprintf(`{
		"project_dir": "/tmp/build_landing_page_0RdscE/scientist-landing-page",
		"files": ["index.html", "styles.css", "script.js", "README.md"],
		"zip_ready": true,
		"notes": "archive prepared at /tmp/build_landing_page_0RdscE/project.zip and uploaded to artifact bus: %s (sha256: a5c393abe7ec3e6e7239389ba65e5a85c0fa9f020c3494787575ecc53654cd5d)."
	}`, downloadURL))

	if len(normalized.Artifacts) != 1 {
		t.Fatalf("artifact count = %d, want one uploaded zip artifact: %#v", len(normalized.Artifacts), normalized.Artifacts)
	}
	artifact := normalized.Artifacts[0]
	if artifact.Path != "project.zip" || artifact.Type != "zip" {
		t.Fatalf("artifact identity = %#v, want project.zip zip", artifact)
	}
	if artifact.ID != "ecaae4ff-adc7-436d-9a38-4e03220b68a6" || artifact.DownloadURL != downloadURL {
		t.Fatalf("artifact download refs = %#v, want id/url parsed", artifact)
	}
	if artifact.Checksum != "a5c393abe7ec3e6e7239389ba65e5a85c0fa9f020c3494787575ecc53654cd5d" {
		t.Fatalf("checksum = %q, want sha256 parsed from notes", artifact.Checksum)
	}
	if !normalized.HasFileBodies || !outputHasUploadedArchive(normalized) {
		t.Fatalf("normalized flags = %#v, want transferable uploaded archive", normalized)
	}
}

func TestProjectBundleQualityAcceptsLooseUploadedZipNotes(t *testing.T) {
	downloadURL := "https://example.test/api/artifacts/ecaae4ff-adc7-436d-9a38-4e03220b68a6/download"
	agent := entity.Agent{Name: "Coder", Role: "coder"}
	task := orchestrationTask{
		Purpose: "Create the HTML/CSS/JS landing page project and package it",
		Prompt:  "Create index.html, styles.css, script.js, then zip project.zip and upload it.",
	}
	assessment := assessAgentOutput(agent, task, fmt.Sprintf(`{
		"project_dir": "/tmp/build_landing_page_0RdscE/scientist-landing-page",
		"files": ["index.html", "styles.css", "script.js", "README.md"],
		"zip_ready": true,
		"notes": "Created landing page; archive prepared at /tmp/build_landing_page_0RdscE/project.zip and uploaded to artifact bus: %s."
	}`, downloadURL))

	if assessment.Status != "done" {
		t.Fatalf("status = %q warnings=%#v errors=%#v, want done", assessment.Status, assessment.Warnings, assessment.Errors)
	}
}

func TestFallbackFinalAnswerIncludesLooseUploadedZipArtifact(t *testing.T) {
	downloadURL := "https://example.test/api/artifacts/ecaae4ff-adc7-436d-9a38-4e03220b68a6/download"
	result := specialistResult{
		AgentName: "Coder",
		Role:      "coder",
		Purpose:   "Create landing page project",
		Status:    "done",
		Content: fmt.Sprintf(`{
			"project_dir": "/tmp/build_landing_page_0RdscE/scientist-landing-page",
			"files": ["index.html", "styles.css", "script.js", "README.md"],
			"zip_ready": true,
			"notes": "archive prepared at /tmp/build_landing_page_0RdscE/project.zip and uploaded to artifact bus: %s."
		}`, downloadURL),
	}

	answer := fallbackFinalAnswer("ทำ landing page html css js แล้ว zip project กลับมา", []specialistResult{result}, nil)
	for _, want := range []string{
		"Generated files:",
		"project.zip [zip]",
		"/api/artifacts/ecaae4ff-adc7-436d-9a38-4e03220b68a6/download",
	} {
		if !strings.Contains(answer, want) {
			t.Fatalf("answer missing %q:\n%s", want, answer)
		}
	}
	if strings.Contains(answer, "https://example.test/api/artifacts/") {
		t.Fatalf("answer should prefer relative artifact download path over stale absolute URL:\n%s", answer)
	}
}

func TestAppendStoredArtifactContentsDoesNotTrustEmptyGeneratedContentsHeading(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&entity.Artifact{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	artifactUC := NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test")
	uc := &ChatUseCase{artifactUseCase: artifactUC}

	if _, err := artifactUC.CreateArtifactFromContent(ArtifactCreateInput{
		ConversationID: "conv-empty-heading",
		Filename:       "hello.html",
		ArtifactType:   "html",
		Status:         "done",
	}, "<!doctype html><html><body>real file body</body></html>"); err != nil {
		t.Fatalf("create artifact: %v", err)
	}
	result := specialistResult{
		AgentName: "Coder",
		Role:      "coder",
		Status:    "done",
		Content:   `{"status":"done","artifacts":[{"path":"hello.html","type":"html"}]}`,
	}

	answer := uc.appendStoredArtifactContents("Generated file contents:\n\n### hello.html", "conv-empty-heading", "สร้างไฟล์ hello.html", []specialistResult{result})

	if !strings.Contains(answer, "```html") || !strings.Contains(answer, "real file body") {
		t.Fatalf("answer did not repair empty generated contents section:\n%s", answer)
	}
}

func TestDirectHubFallbackFormatsAndStoresArtifactOutput(t *testing.T) {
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
	if err := db.AutoMigrate(&entity.Conversation{}, &entity.Message{}, &entity.Agent{}, &entity.Task{}, &entity.Artifact{}, &entity.OrchestrationJob{}, &entity.AgentUsage{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}

	var hubCalls int
	hubServer := newHermesTestServer(func(input string) string {
		hubCalls++
		if hubCalls == 1 {
			return `{"tasks":[]}`
		}
		return `{"artifacts":[{"content":"<!doctype html><html><body><h1>Hello Artifact</h1></body></html>"}]}`
	})
	defer hubServer.Close()
	coderServer := newHermesTestServer(func(input string) string {
		return "unexpected coder call"
	})
	defer coderServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	now := time.Now()
	hub := entity.Agent{ID: "hub-direct-artifact", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto", CreatedAt: now, UpdatedAt: now}
	coder := entity.Agent{ID: "coder-direct-artifact", Name: "Coder", URL: coderServer.URL, Model: "test", Role: "coder", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, coder} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}
	convID := "conv-direct-artifact"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "direct artifact", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	uc.SetArtifactUseCase(NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test"))
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "สร้างไฟล์ hello.html อย่างง่าย แล้วส่งกลับมาเป็น artifacts[].content"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	if !strings.Contains(answer, "Generated file contents") || !strings.Contains(answer, "```html") || !strings.Contains(answer, "Hello Artifact") {
		t.Fatalf("answer missing formatted artifact content:\n%s", answer)
	}
	artifacts, err := artifactRepo.GetArtifactsByConversationID(convID)
	if err != nil {
		t.Fatalf("get artifacts: %v", err)
	}
	if len(artifacts) != 1 || artifacts[0].Filename != "hello.html" || artifacts[0].ArtifactType != "html" {
		t.Fatalf("artifacts = %#v, want stored hello.html", artifacts)
	}
	if hubCalls != 2 {
		t.Fatalf("hubCalls = %d, want planner + direct fallback", hubCalls)
	}
}

func TestFinalDeliveryDoesNotPersistDuplicateArtifacts(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&entity.Conversation{}, &entity.Message{}, &entity.Agent{}, &entity.Task{}, &entity.Artifact{}, &entity.OrchestrationJob{}, &entity.AgentUsage{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	uc := NewChatUseCase(adapterRepo.NewHermesRepository("", "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	uc.SetArtifactUseCase(NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test"))

	now := time.Now()
	convID := "conv-final-no-duplicates"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, Title: "final", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-final-no-duplicates"}

	uc.recordBlackboardEntry(convID, nil, runtime, 0, "root", "Hub", "orchestrator", "final_delivery_answer", "Final delivery answer", "Generated file contents:\n\n```html\n<!doctype html><html><body>final copy</body></html>\n```", "done", skipArtifactPersistMetadata())

	artifacts, err := artifactRepo.GetArtifactsByConversationID(convID)
	if err != nil {
		t.Fatalf("get artifacts: %v", err)
	}
	if len(artifacts) != 0 {
		t.Fatalf("artifact count = %d, want no artifacts from final answer", len(artifacts))
	}
	tasks, err := taskRepo.GetTasksByConversationID(convID)
	if err != nil {
		t.Fatalf("get tasks: %v", err)
	}
	var blackboardCount, artifactTaskCount int
	for _, task := range tasks {
		switch task.Kind {
		case "blackboard":
			blackboardCount++
		case "artifact":
			artifactTaskCount++
		}
	}
	if blackboardCount != 1 || artifactTaskCount != 0 {
		t.Fatalf("blackboard/artifact task counts = %d/%d, want 1/0; tasks=%#v", blackboardCount, artifactTaskCount, tasks)
	}
}

func TestFinalSynthesisPersistsInlineArtifactContent(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&entity.Task{}, &entity.Artifact{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	uc := &ChatUseCase{
		taskRepo:        taskRepo,
		artifactUseCase: NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test"),
	}

	convID := "conv-final-inline-artifact"
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-final-inline-artifact"}
	finalAnswer := `{"artifacts":[{"path":"hello.html","type":"html","content":"<!doctype html><html><body><h1>Hello</h1></body></html>"}]}`
	uc.recordBlackboardEntry(convID, nil, runtime, 0, "root", "Hub", "orchestrator", "final_synthesis", "Final synthesis", finalAnswer, "done", skipArtifactPersistUnlessInlineContent(finalAnswer))

	artifacts, err := artifactRepo.GetArtifactsByConversationID(convID)
	if err != nil {
		t.Fatalf("get artifacts: %v", err)
	}
	if len(artifacts) != 1 {
		t.Fatalf("artifact count = %d, want 1", len(artifacts))
	}
	if artifacts[0].Filename != "hello.html" || artifacts[0].ArtifactType != "html" {
		t.Fatalf("artifact = %#v, want stored hello.html", artifacts[0])
	}
	reader, err := fileStorage.Open(artifacts[0].StoragePath)
	if err != nil {
		t.Fatalf("open artifact: %v", err)
	}
	defer reader.Close()
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	if !strings.Contains(string(content), "<h1>Hello</h1>") {
		t.Fatalf("stored content = %q, want hello html", string(content))
	}
}

func TestFinalSynthesisPersistsPlainMarkdownFileAnswer(t *testing.T) {
	dbName := "file:" + strings.ReplaceAll(t.Name(), "/", "_") + "?mode=memory&cache=shared"
	db, err := gorm.Open(sqlite.Open(dbName), &gorm.Config{})
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	if err := db.AutoMigrate(&entity.Task{}, &entity.Artifact{}); err != nil {
		t.Fatalf("migrate db: %v", err)
	}
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	artifactRepo := adapterRepo.NewSQLiteArtifactRepository(db)
	fileStorage, err := adapterStorage.NewFileArtifactStorage(t.TempDir())
	if err != nil {
		t.Fatalf("storage: %v", err)
	}
	uc := &ChatUseCase{
		taskRepo:        taskRepo,
		artifactUseCase: NewArtifactUseCase(artifactRepo, fileStorage, "http://backend.test"),
	}

	userRequest := "สรุปรวม เป็นไฟล์ comparison.md ให้หน่อย"
	finalAnswer := "ได้เลย นี่คือเนื้อหาสำหรับไฟล์ comparison.md:\n\n# Go vs Rust\n\nBackend comparison."
	enriched := enrichArtifactOutput(finalAnswer, userRequest)
	if !finalSynthesisArtifactAnswerShouldPersist(finalAnswer, enriched, userRequest) {
		t.Fatalf("enriched answer was not considered persistable: %s", enriched)
	}
	convID := "conv-final-plain-md-artifact"
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-final-plain-md-artifact"}
	uc.recordBlackboardEntry(convID, nil, runtime, 0, "root", "Hub", "orchestrator", "final_synthesis_artifact", "Final requested artifact", enriched, "done", skipArtifactPersistUnlessInlineContent(enriched))

	artifacts, err := artifactRepo.GetArtifactsByConversationID(convID)
	if err != nil {
		t.Fatalf("get artifacts: %v", err)
	}
	if len(artifacts) != 1 {
		t.Fatalf("artifact count = %d, want 1", len(artifacts))
	}
	if artifacts[0].Filename != "comparison.md" || artifacts[0].ArtifactType != "markdown" {
		t.Fatalf("artifact = %#v, want stored comparison.md markdown", artifacts[0])
	}
	reader, err := fileStorage.Open(artifacts[0].StoragePath)
	if err != nil {
		t.Fatalf("open artifact: %v", err)
	}
	defer reader.Close()
	content, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("read artifact: %v", err)
	}
	if !strings.Contains(string(content), "# Go vs Rust") || strings.Contains(string(content), "ได้เลย") {
		t.Fatalf("stored content = %q, want markdown body without chat preamble", string(content))
	}
}

func TestHydratedBlackboardReusesSuccessfulTaskOnRetry(t *testing.T) {
	uc, convRepo, _, taskRepo, _ := newOrchestrationTestHarness(t, "")
	now := time.Now()
	convID := "conv-reuse"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, Title: "reuse", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	agent := entity.Agent{ID: "researcher", Name: "Researcher", Role: "researcher"}
	task := orchestrationTask{
		ID:      "research_task",
		AgentID: agent.ID,
		Purpose: "Research topic",
		Prompt:  "Find facts",
	}
	metadata, _ := json.Marshal(map[string]string{
		"job_id":         "job-reuse",
		"key":            "research_task",
		"category":       "research",
		"task_signature": taskSignature(agent, task),
	})
	cached := entity.Task{
		ID:             "blackboard-reuse",
		ConversationID: convID,
		CallID:         "cached-call",
		Round:          1,
		Kind:           "blackboard",
		Status:         "done",
		FromAgent:      "Researcher",
		ToRole:         "researcher",
		Label:          "Research topic",
		Detail:         "cached research result",
		Metadata:       string(metadata),
		CreatedAt:      now,
		UpdatedAt:      now,
		CompletedAt:    &now,
	}
	if err := taskRepo.CreateTask(&cached); err != nil {
		t.Fatalf("create cached task: %v", err)
	}

	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-reuse"}
	uc.hydrateRuntimeBlackboard(convID, runtime)
	aiService := &recordingAIService{reply: "fresh result"}
	result := uc.executeAgentTask(convID, nil, 1, "root", "Hub", nil, "do research", task, agent, 1, map[string]bool{agent.ID: true}, runtime)

	if aiService.calls != 0 {
		t.Fatalf("ai calls = %d, want cached result without agent call", aiService.calls)
	}
	if result.Content != "cached research result" || result.CallID != "cached-call" || result.Status != "done" {
		t.Fatalf("result = %#v, want cached blackboard result", result)
	}
}

func TestCachedBlackboardRequiresMatchingTaskSignature(t *testing.T) {
	agent := entity.Agent{ID: "researcher", Name: "Researcher", Role: "researcher"}
	oldTask := orchestrationTask{ID: "research_task", AgentID: agent.ID, Purpose: "Research topic", Prompt: "Find 20 facts"}
	newTask := orchestrationTask{ID: "research_task", AgentID: agent.ID, Purpose: "Research topic", Prompt: "Find 50 facts"}
	entries := []blackboardEntry{{
		ID:        "entry-old",
		CallID:    "cached-call",
		AgentName: "Researcher",
		Role:      "researcher",
		Key:       "research_task",
		Label:     "Research topic",
		Content:   "old cached research",
		Status:    "done",
		Metadata: map[string]string{
			"task_signature": taskSignature(agent, oldTask),
		},
	}}

	if cached := findCachedBlackboardResult(entries, agent, newTask); cached != nil {
		t.Fatalf("cached = %#v, want no reuse for mismatched task signature", cached)
	}
}

func TestQualityGateMarksShortStructuredDatasetPartial(t *testing.T) {
	agent := entity.Agent{Name: "Researcher", Role: "researcher"}
	task := orchestrationTask{Purpose: "รวบรวมข้อมูลนักวิทยาศาสตร์ 20 คน", Prompt: "Return JSON records"}
	assessment := assessAgentOutput(agent, task, `{"scientists":[{"name":"A"},{"name":"B"}]}`)

	if assessment.Status != "partial" {
		t.Fatalf("status = %q, want partial; assessment=%#v", assessment.Status, assessment)
	}
	if !containsAll(strings.Join(assessment.Warnings, "\n"), "20", "2 detectable record") {
		t.Fatalf("warnings = %#v, want record-count warning", assessment.Warnings)
	}
}

func TestTaskSignatureIncludesDependencyContext(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build", AgentID: agent.ID, Purpose: "Build from research", Prompt: "Use the research", DependsOn: []string{"research"}}
	firstEntries := []blackboardEntry{{
		Key:      "research",
		Label:    "Research",
		Content:  "dataset version one",
		Status:   "done",
		Metadata: map[string]string{"task_id": "research"},
	}}
	secondEntries := []blackboardEntry{{
		Key:      "research",
		Label:    "Research",
		Content:  "dataset version two",
		Status:   "done",
		Metadata: map[string]string{"task_id": "research"},
	}}

	if taskSignature(agent, task, firstEntries) == taskSignature(agent, task, secondEntries) {
		t.Fatal("task signature did not change when dependency content changed")
	}
}

func TestAgentTaskContractCarriesExpectedOutputRules(t *testing.T) {
	agent := entity.Agent{ID: "coder", Name: "Coder", Role: "coder"}
	task := orchestrationTask{ID: "build", AgentID: agent.ID, Purpose: "Build landing page", Prompt: "Create HTML CSS JS files from 20 records"}
	messages := directAgentMessages(agent, "Hub", 1, 1, "call-1", "root", "build page", task, "Shared data", "Artifact transfer test instruction.")
	joined := messagesToText(messages)

	for _, want := range []string{"hermes-task-contract/v1", "Task contract JSON", "artifact_policy", "Return complete file contents"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("contract prompt missing %q:\n%s", want, joined)
		}
	}
}

func TestNormalizeAgentOutputSupportsGenericArtifacts(t *testing.T) {
	output := normalizeAgentOutput(`{
		"reports": [{"path": "review.md", "markdown": "# Review\nLooks good"}],
		"datasets": [{"path": "data.csv", "csv": "name,score\nA,1"}],
		"images": [{"image_path": "chart.png", "purpose": "chart preview"}],
		"command_outputs": [{"command_output": "go test ./... ok"}]
	}`)

	if len(output.Artifacts) < 1 {
		t.Fatalf("artifacts = %#v, want generic artifacts", output.Artifacts)
	}
	foundMarkdown := false
	for _, artifact := range output.Artifacts {
		if artifact.Type == "markdown" && strings.Contains(artifact.Content, "Review") {
			foundMarkdown = true
		}
	}
	if !foundMarkdown {
		t.Fatalf("artifacts = %#v, want markdown artifact from reports", output.Artifacts)
	}
}

func TestNormalizeAgentOutputDetectsNestedStructuredDataWithoutFakeArtifact(t *testing.T) {
	content := `{
		"status": "done",
		"summary": "collected 10 scientists",
		"data": {
			"source_url": "https://example.test/source",
			"scientists": [
				{"name": "Galileo Galilei", "field": "Physics", "source_url": "https://example.test/galileo"},
				{"name": "Isaac Newton", "field": "Classical mechanics", "source_url": "https://example.test/newton"}
			],
			"record_count": 2
		},
		"artifacts": []
	}`

	output := normalizeAgentOutput(content)
	if output.DataKind != "scientists" || output.DataRecords != 2 {
		t.Fatalf("structured data = %s/%d, want scientists/2", output.DataKind, output.DataRecords)
	}
	if len(output.Artifacts) != 0 {
		t.Fatalf("artifacts = %#v, want no fake artifacts from summary/data envelope", output.Artifacts)
	}
	if !strings.Contains(strings.Join(output.DataSamples, "\n"), "Galileo Galilei - Physics") {
		t.Fatalf("samples = %#v, want scientist sample", output.DataSamples)
	}
}

func TestStructuredDataEnvelopeAssessmentStaysDone(t *testing.T) {
	agent := entity.Agent{ID: "researcher", Name: "Researcher", Role: "researcher"}
	task := orchestrationTask{ID: "research", Purpose: "Collect concise data for 2 scientists", Prompt: "Return structured scientist data"}
	content := `{
		"status": "done",
		"summary": "collected scientists",
		"data": {
			"scientists": [
				{"name": "Galileo Galilei", "field": "Physics"},
				{"name": "Isaac Newton", "field": "Classical mechanics"}
			]
		}
	}`

	assessment := assessAgentOutput(agent, task, content)
	if assessment.Status != "done" || len(assessment.Warnings) != 0 {
		t.Fatalf("assessment = %#v, want done without warnings", assessment)
	}
}

func TestDAGRetriesOnlyFailedTaskAndThenContinuesDependents(t *testing.T) {
	uc, convRepo, agentRepo, _, _ := newOrchestrationTestHarness(t, "")
	now := time.Now()
	convID := "conv-dag-retry-node"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, Title: "dag retry", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	firstCalls := 0
	firstServer := newHermesTestServer(func(input string) string {
		firstCalls++
		if firstCalls == 1 {
			return `{"status":"error","error":"temporary parse failure"}`
		}
		return `{"status":"done","summary":"research recovered","data":{"records":[{"name":"A"}]}}`
	})
	defer firstServer.Close()
	secondCalls := 0
	secondServer := newHermesTestServer(func(input string) string {
		secondCalls++
		if !strings.Contains(input, "research recovered") {
			t.Fatalf("dependent did not receive recovered upstream output:\n%s", input)
		}
		return `{"status":"done","summary":"built from recovered data"}`
	})
	defer secondServer.Close()

	first := entity.Agent{ID: "first-retry", Name: "Researcher", URL: firstServer.URL, Model: "test", Role: "researcher", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	second := entity.Agent{ID: "second-after-retry", Name: "Coder", URL: secondServer.URL, Model: "test", Role: "coder", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{first, second} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-dag-retry-node"}
	results := uc.runDAGAgentTasks(convID, nil, 1, runtime.jobID, "Hub", []entity.Agent{first, second}, "do work", []orchestrationTask{
		{ID: "research", AgentID: first.ID, Purpose: "Research", Prompt: "Return structured research"},
		{ID: "build", AgentID: second.ID, Purpose: "Build", Prompt: "Use research result", DependsOn: []string{"research"}},
	}, 1, map[string]bool{}, runtime, 1)

	if firstCalls != 2 || secondCalls != 1 {
		t.Fatalf("calls = first:%d second:%d, want first retried once and second once", firstCalls, secondCalls)
	}
	if len(results) != 2 || results[0].TaskID != "research" || results[0].Status != "done" || results[1].TaskID != "build" || results[1].Status != "done" {
		t.Fatalf("results = %#v, want recovered research then build", results)
	}
	if state, ok := runtime.dagTaskState("research"); !ok || state.Status != "done" || state.Attempt != 2 {
		t.Fatalf("research DAG state = %#v ok=%v, want done attempt 2", state, ok)
	}
}

func TestSynthesisSummaryDoesNotDumpFullStructuredDataset(t *testing.T) {
	content := `{"scientists":[{"name":"A","field":"Physics","source_url":"https://example.test/a"},{"name":"B","field":"Math","source_url":"https://example.test/b"}],"notes":"full source checked"}`
	summary := summarizeResultContent(specialistResult{AgentName: "Researcher", Role: "researcher", Content: content, Status: "done"}, 1000)

	if !strings.Contains(summary, "Research dataset: 2 scientists record") || !strings.Contains(summary, "A - Physics") {
		t.Fatalf("summary did not include dataset shape/sample:\n%s", summary)
	}
	if strings.Contains(summary, `"scientists"`) || strings.Contains(summary, `"notes"`) {
		t.Fatalf("summary dumped raw JSON instead of compact structured summary:\n%s", summary)
	}
}

func TestProviderFailuresDoNotAutoRetryWholeJob(t *testing.T) {
	if shouldAutoRetryOrchestrationJob(providerOutputError{Message: "API call failed after 3 retries: HTTP 429: The usage limit has been reached"}) {
		t.Fatal("provider-generated failures should not auto retry the whole orchestration job")
	}
	if providerFailureFromOutput("Error code: 401 - {'error': {'message': 'Your authentication token has been invalidated.', 'type': 'invalid_request_error', 'code': 'token_invalidated'}, 'status': 401}") == nil {
		t.Fatal("provider auth failures should be detected from Hermes text output")
	}
	if shouldAutoRetryOrchestrationJob(errors.New("agent call timed out after 1m30s")) {
		t.Fatal("call timeouts should not auto retry the whole orchestration job after per-call retries")
	}
	if !shouldAutoRetryOrchestrationJob(errors.New("database write failed")) {
		t.Fatal("non-provider infrastructure errors should still be eligible for job retry")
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
	if err := db.AutoMigrate(&entity.Conversation{}, &entity.Message{}, &entity.Agent{}, &entity.Task{}, &entity.Artifact{}, &entity.OrchestrationJob{}, &entity.AgentUsage{}); err != nil {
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

func TestOrchestrateStopsAfterRequestedArtifactWithoutExtraHubCalls(t *testing.T) {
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

	var hubMu sync.Mutex
	hubCalls := 0
	hubServer := newHermesTestServer(func(input string) string {
		hubMu.Lock()
		defer hubMu.Unlock()
		hubCalls++
		if hubCalls > 1 {
			return "unexpected extra hub call"
		}
		return `{"tasks":[{"id":"research","agent_id":"researcher","purpose":"Research one scientist","prompt":"Return structured source data","depends_on":[]},{"id":"build","agent_id":"coder","purpose":"Build landing page HTML","prompt":"Use the research result and return filename plus html","depends_on":["research"]}]}`
	})
	defer hubServer.Close()

	researcherServer := newHermesTestServer(func(input string) string {
		return `{"scientists":[{"name":"Ada Lovelace","field":"Computer programming","source_url":"https://example.test/ada"}]}`
	})
	defer researcherServer.Close()
	coderServer := newHermesTestServer(func(input string) string {
		if !strings.Contains(input, "Ada Lovelace") {
			t.Fatalf("coder did not receive research context:\n%s", input)
		}
		return `{"filename":"scientists_landing.html","html":"<!doctype html><html><body>Ada Lovelace</body></html>","summary":"built one-file page"}`
	})
	defer coderServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)

	now := time.Now()
	hub := entity.Agent{ID: "hub-artifact-fast-path", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto", CreatedAt: now, UpdatedAt: now}
	researcher := entity.Agent{ID: "researcher", Name: "Researcher", URL: researcherServer.URL, Model: "test", Role: "researcher", Capabilities: "research", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	coder := entity.Agent{ID: "coder", Name: "Coder", URL: coderServer.URL, Model: "test", Role: "coder", Capabilities: "code", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, researcher, coder} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	convID := "conv-artifact-fast-path"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "fast path", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "Find one scientist and make a landing page html"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	if !strings.Contains(answer, "Generated file contents") || !strings.Contains(answer, "<!doctype html>") {
		t.Fatalf("answer missing artifact content:\n%s", answer)
	}
	hubMu.Lock()
	defer hubMu.Unlock()
	if hubCalls != 1 {
		t.Fatalf("hubCalls = %d, want only initial planning call", hubCalls)
	}
}

func TestOrchestrateStopsAfterProjectUploadFailureWithoutRetryRound(t *testing.T) {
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

	var hubMu sync.Mutex
	hubCalls := 0
	hubServer := newHermesTestServer(func(input string) string {
		hubMu.Lock()
		defer hubMu.Unlock()
		hubCalls++
		if hubCalls > 1 {
			return `{"tasks":[{"id":"unexpected_retry","agent_id":"coder","purpose":"Unexpected retry","prompt":"This should not run","depends_on":[]}]}`
		}
		return `{"tasks":[{"id":"research_upload_api","agent_id":"researcher","purpose":"Determine how to upload project.zip to /api/artifacts and obtain download_url","prompt":"Find the correct artifact upload endpoint/contract for /api/artifacts.","depends_on":[]},{"id":"build_project","agent_id":"coder","purpose":"Scaffold Go + Angular hello-world project, zip to project.zip, upload to /api/artifacts, return download_url","prompt":"Create project.zip and upload to /api/artifacts.","depends_on":["research_upload_api"]}]}`
	})
	defer hubServer.Close()

	coderServer := newHermesTestServer(func(input string) string {
		if strings.Contains(input, "Find the correct artifact upload endpoint") {
			t.Fatalf("redundant upload API research dependency leaked into coder prompt:\n%s", input)
		}
		return `{"project_name":"go-angular-hello","tree_overview":["go-angular-hello/","go-angular-hello/backend/main.go","go-angular-hello/frontend/package.json"],"zip":{"filename":"project.zip","sha256":"abc123"},"upload":{"request":"curl -F \"file=@/home/coder/project.zip\" http://127.0.0.1:8642/api/artifacts","http_status":404,"raw_response":"404: Not Found"},"download_url":""}`
	})
	defer coderServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)

	now := time.Now()
	hub := entity.Agent{ID: "hub-upload-failure", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto", CreatedAt: now, UpdatedAt: now}
	researcher := entity.Agent{ID: "researcher", Name: "Researcher", URL: "http://unused-researcher.test", Model: "test", Role: "researcher", Capabilities: "research", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	coder := entity.Agent{ID: "coder", Name: "Coder", URL: coderServer.URL, Model: "test", Role: "coder", Capabilities: "code", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, researcher, coder} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	convID := "conv-upload-failure"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "upload failure", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	uc.SetArtifactUseCase(NewArtifactUseCase(nil, nil, "http://backend.test"))
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "Create a Golang + Angular project, zip as project.zip, upload through /api/artifacts, and return download_url"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	for _, want := range []string{"project.zip", "Upload HTTP status: 404", "404: Not Found"} {
		if !strings.Contains(answer, want) {
			t.Fatalf("answer missing %q:\n%s", want, answer)
		}
	}
	hubMu.Lock()
	defer hubMu.Unlock()
	if hubCalls != 1 {
		t.Fatalf("hubCalls = %d, want no retry planning round", hubCalls)
	}
}

func TestOrchestrateStopsWhenProjectUploadNeedsApprovalWithoutRetryRound(t *testing.T) {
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

	var hubMu sync.Mutex
	hubCalls := 0
	hubServer := newHermesTestServer(func(input string) string {
		hubMu.Lock()
		defer hubMu.Unlock()
		hubCalls++
		if hubCalls > 1 {
			return `{"tasks":[{"id":"unexpected_retry","agent_id":"coder","purpose":"Unexpected retry","prompt":"This should not run","depends_on":[]}]}`
		}
		return `{"tasks":[{"id":"build_project","agent_id":"coder","purpose":"Create a minimal Go + Angular hello-world project, zip it, upload to artifact store, and return download_url","prompt":"Create project.zip and upload to /api/artifacts.","depends_on":[]}]}`
	})
	defer hubServer.Close()

	coderServer := newHermesTestServer(func(input string) string {
		if !strings.Contains(input, `"authorization"`) || !strings.Contains(input, "do not guess another URL") {
			t.Fatalf("coder prompt missing upload authorization/URL guard:\n%s", input)
		}
		return "ต้องขออนุญาตก่อนอัปโหลด เพราะคำสั่งจะส่งไฟล์ไปที่ http://172.17.192.1:3000/api/artifacts ซึ่งเป็น IP ภายในและเป็น HTTP (ไม่เข้ารหัส) ระบบเลยบล็อกไว้ชั่วคราว\n\nยืนยันให้ฉันรันคำสั่งอัปโหลดนี้ไหม?\n\nถ้าอนุญาต ฉันจะดำเนินการอัปโหลดแล้วส่ง download_url กลับทันที"
	})
	defer coderServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)

	now := time.Now()
	hub := entity.Agent{ID: "hub-upload-approval", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto", CreatedAt: now, UpdatedAt: now}
	coder := entity.Agent{ID: "coder", Name: "Coder", URL: coderServer.URL, Model: "test", Role: "coder", Capabilities: "code", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, coder} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	convID := "conv-upload-approval"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "upload approval", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	uc.SetArtifactUseCase(NewArtifactUseCase(nil, nil, "http://backend.test"))
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "Create a Golang + Angular project, zip as project.zip, upload through /api/artifacts, and return download_url"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	if !strings.Contains(answer, "ต้องขออนุญาตก่อนอัปโหลด") {
		t.Fatalf("answer missing approval-block detail:\n%s", answer)
	}
	hubMu.Lock()
	defer hubMu.Unlock()
	if hubCalls != 1 {
		t.Fatalf("hubCalls = %d, want no retry planning round", hubCalls)
	}
}

func TestOrchestrateStopsWhenProjectCleanupNeedsApprovalWithoutRetryRound(t *testing.T) {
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

	var hubMu sync.Mutex
	hubCalls := 0
	hubServer := newHermesTestServer(func(input string) string {
		hubMu.Lock()
		defer hubMu.Unlock()
		hubCalls++
		if hubCalls > 1 {
			return `{"tasks":[{"id":"unexpected_retry","agent_id":"coder","purpose":"Unexpected retry","prompt":"This should not run","depends_on":[]}]}`
		}
		return `{"tasks":[{"id":"build_project","agent_id":"coder","purpose":"Create a minimal Go + Angular hello-world project, zip it, upload to artifact store, and return download_url","prompt":"Create project.zip and upload to /api/artifacts.","depends_on":[]}]}`
	})
	defer hubServer.Close()

	coderServer := newHermesTestServer(func(input string) string {
		if !strings.Contains(input, "filesystem_safety") {
			t.Fatalf("coder prompt missing filesystem safety rules:\n%s", input)
		}
		return "ระบบต้องขออนุญาตก่อนลบไฟล์/โฟลเดอร์ในพาธ root นี้ ต้องการให้ลบไฟล์ส่วนเกิน (README.txt, proxy.conf.json, styles.css และโฟลเดอร์ backend/cmd) ไหม?"
	})
	defer coderServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)

	now := time.Now()
	hub := entity.Agent{ID: "hub-cleanup-approval", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto", CreatedAt: now, UpdatedAt: now}
	coder := entity.Agent{ID: "coder", Name: "Coder", URL: coderServer.URL, Model: "test", Role: "coder", Capabilities: "code", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, coder} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	convID := "conv-cleanup-approval"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "cleanup approval", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	uc.SetArtifactUseCase(NewArtifactUseCase(nil, nil, "http://backend.test"))
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "Create a Golang + Angular project, zip as project.zip, upload through /api/artifacts, and return download_url"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	if !strings.Contains(answer, "ระบบต้องขออนุญาตก่อนลบไฟล์") {
		t.Fatalf("answer missing cleanup-block detail:\n%s", answer)
	}
	hubMu.Lock()
	defer hubMu.Unlock()
	if hubCalls != 1 {
		t.Fatalf("hubCalls = %d, want no retry planning round", hubCalls)
	}
}

func TestOrchestrateNonArtifactRequestStillUsesSynthesis(t *testing.T) {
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

	var hubMu sync.Mutex
	hubCalls := 0
	hubServer := newHermesTestServer(func(input string) string {
		hubMu.Lock()
		defer hubMu.Unlock()
		hubCalls++
		switch {
		case containsAll(input, "Return strict JSON only", `"tasks"`, "Planning round: 1"):
			return `{"tasks":[{"id":"research","agent_id":"researcher","purpose":"Research topic","prompt":"Return a concise summary","depends_on":[]}]}`
		case containsAll(input, "Return strict JSON only", `"tasks"`, "Planning round: 2"):
			return `{"tasks":[]}`
		case containsAll(input, `"scores"`, "Specialist results"):
			return `{"scores":[{"call_id":"ignored","agent_name":"Researcher","score":0.8,"reason":"useful summary"}]}`
		default:
			return "final synthesized research answer"
		}
	})
	defer hubServer.Close()

	researcherServer := newHermesTestServer(func(input string) string {
		return "Research summary without any artifact or file output."
	})
	defer researcherServer.Close()

	convRepo := adapterRepo.NewSQLiteConversationRepository(db)
	agentRepo := adapterRepo.NewSQLiteAgentRepository(db)
	taskRepo := adapterRepo.NewSQLiteTaskRepository(db)
	orchestrationRepo := adapterRepo.NewSQLiteOrchestrationRepository(db)

	now := time.Now()
	hub := entity.Agent{ID: "hub-non-artifact", Name: "Hub", URL: hubServer.URL, Model: "test", Role: "orchestrator", IsHub: true, DelegationPolicy: "auto", CreatedAt: now, UpdatedAt: now}
	researcher := entity.Agent{ID: "researcher", Name: "Researcher", URL: researcherServer.URL, Model: "test", Role: "researcher", Capabilities: "research", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, researcher} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}

	convID := "conv-non-artifact"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "non artifact", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	uc := NewChatUseCase(adapterRepo.NewHermesRepository(hubServer.URL, "", "test"), convRepo, agentRepo, taskRepo, orchestrationRepo)
	answer, err := uc.OrchestrateMessageWithMode(convID, hub.ID, "auto", []map[string]string{{"role": "user", "content": "Research this topic and explain it clearly"}}, nil)
	if err != nil {
		t.Fatalf("orchestrate: %v", err)
	}
	if answer != "final synthesized research answer" {
		t.Fatalf("answer = %q, want synthesized answer", answer)
	}
	hubMu.Lock()
	defer hubMu.Unlock()
	if hubCalls < 3 {
		t.Fatalf("hubCalls = %d, want planner/scoring/synthesis calls for non-artifact request", hubCalls)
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

func TestDAGRunsDependentTaskWithDependencyFailureContext(t *testing.T) {
	uc, convRepo, agentRepo, _, _ := newOrchestrationTestHarness(t, "")

	failingServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer failingServer.Close()

	dependentCalled := false
	dependentSawWarning := false
	dependentServer := newHermesTestServer(func(input string) string {
		dependentCalled = true
		dependentSawWarning = strings.Contains(input, "Dependency warning")
		return "dependent continued with fallback context"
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

	if !dependentCalled {
		t.Fatal("dependent task did not run with degraded dependency context")
	}
	if !dependentSawWarning {
		t.Fatal("dependent task did not receive dependency warning")
	}
	if len(results) != 2 || results[0].TaskID != "first" || results[0].Status != "error" || results[1].TaskID != "second" || results[1].Status != "done" {
		t.Fatalf("results = %#v, want failed first plus completed dependent task", results)
	}
}

func TestDAGSkipsReviewerWhenDependencyFailed(t *testing.T) {
	uc, convRepo, agentRepo, _, _ := newOrchestrationTestHarness(t, "")

	failingServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusInternalServerError)
	}))
	defer failingServer.Close()

	reviewerCalled := false
	reviewerServer := newHermesTestServer(func(input string) string {
		reviewerCalled = true
		return "review should not run"
	})
	defer reviewerServer.Close()

	now := time.Now()
	hub := entity.Agent{ID: "hub-review-skip", Name: "Hub", URL: failingServer.URL, Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	coder := entity.Agent{ID: "coder-fails", Name: "Coder", URL: failingServer.URL, Model: "test", Role: "coder", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	reviewer := entity.Agent{ID: "reviewer-skip", Name: "Reviewer", URL: reviewerServer.URL, Model: "test", Role: "reviewer", DelegationPolicy: "disabled", CreatedAt: now, UpdatedAt: now}
	for _, agent := range []entity.Agent{hub, coder, reviewer} {
		if err := agentRepo.CreateAgent(&agent); err != nil {
			t.Fatalf("create agent %s: %v", agent.Name, err)
		}
	}
	convID := "conv-review-skip"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "review-skip", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}

	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-review-skip"}
	results := uc.runDAGAgentTasks(convID, nil, 1, runtime.jobID, "Hub", []entity.Agent{coder, reviewer}, "do work", []orchestrationTask{
		{ID: "code", AgentID: coder.ID, Purpose: "create code", Prompt: "code"},
		{ID: "review", AgentID: reviewer.ID, Purpose: "review coder output", Prompt: "review code quality", DependsOn: []string{"code"}},
	}, 1, map[string]bool{}, runtime, 1)

	if reviewerCalled {
		t.Fatal("reviewer ran even though its required coder dependency failed")
	}
	if len(results) != 2 || results[0].TaskID != "code" || results[0].Status != "error" || results[1].TaskID != "review" || results[1].Status != "skipped" {
		t.Fatalf("results = %#v, want failed code plus skipped review", results)
	}
}

func TestNestedCallPlanningFailureFallsBackToDirectTask(t *testing.T) {
	uc, _, _, _, _ := newOrchestrationTestHarness(t, "")
	aiService := &planningFallbackAIService{}
	analyst := entity.Agent{ID: "analyst", Name: "Analyst", Role: "analyst", Model: "test", DelegationPolicy: "always"}
	helper := entity.Agent{ID: "reviewer", Name: "Reviewer", Role: "reviewer", Model: "test"}
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-fallback"}

	output, err := uc.runAgentWithNestedCalls(
		"conv-fallback",
		nil,
		1,
		"call-fallback",
		"root",
		"Hub",
		aiService,
		analyst,
		[]entity.Agent{helper},
		"make a landing page",
		orchestrationTask{ID: "analyze", AgentID: analyst.ID, Purpose: "Analyze workspace data", Prompt: "Use workspace data"},
		1,
		map[string]bool{analyst.ID: true},
		runtime,
	)
	if err != nil {
		t.Fatalf("runAgentWithNestedCalls returned error: %v", err)
	}
	if output != "direct result" {
		t.Fatalf("output = %q, want direct fallback result", output)
	}
	if aiService.calls != 3 {
		t.Fatalf("calls = %d, want 2 planning attempts plus 1 direct fallback", aiService.calls)
	}
	if !strings.Contains(aiService.lastInput, "Delegated purpose:") || !strings.Contains(aiService.lastInput, "Task:") {
		t.Fatalf("direct fallback did not receive direct task prompt:\n%s", aiService.lastInput)
	}
}

func TestAutoSpecialistRunsDirectWithoutCallPlanning(t *testing.T) {
	uc, _, _, _, _ := newOrchestrationTestHarness(t, "")
	aiService := &recordingAIService{reply: "direct result"}
	researcher := entity.Agent{ID: "researcher", Name: "Researcher", Role: "researcher", Model: "test", DelegationPolicy: "auto"}
	helper := entity.Agent{ID: "coder", Name: "Coder", Role: "coder", Model: "test"}
	runtime := &orchestrationRuntime{ctx: context.Background(), jobID: "job-direct-specialist"}

	output, err := uc.runAgentWithNestedCalls(
		"conv-direct-specialist",
		nil,
		1,
		"call-direct-specialist",
		"root",
		"Hub",
		aiService,
		researcher,
		[]entity.Agent{helper},
		"research the topic",
		orchestrationTask{ID: "research", AgentID: researcher.ID, Purpose: "Research topic", Prompt: "Find facts"},
		1,
		map[string]bool{researcher.ID: true},
		runtime,
	)
	if err != nil {
		t.Fatalf("runAgentWithNestedCalls returned error: %v", err)
	}
	if output != "direct result" {
		t.Fatalf("output = %q, want direct result", output)
	}
	if aiService.calls != 1 {
		t.Fatalf("calls = %d, want direct task only", aiService.calls)
	}
	if strings.Contains(aiService.lastInput, "Return strict JSON only") {
		t.Fatalf("auto specialist was sent call planning prompt:\n%s", aiService.lastInput)
	}
	if !strings.Contains(aiService.lastInput, "Output contract:") {
		t.Fatalf("direct prompt missing output contract:\n%s", aiService.lastInput)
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

func TestRetryPreservesPreviousAttemptTrace(t *testing.T) {
	uc, convRepo, agentRepo, taskRepo, orchestrationRepo := newOrchestrationTestHarness(t, "")

	now := time.Now()
	hub := entity.Agent{ID: "hub-retry-preserve", Name: "Hub", URL: "http://example.test", Model: "test", Role: "orchestrator", IsHub: true, CreatedAt: now, UpdatedAt: now}
	if err := agentRepo.CreateAgent(&hub); err != nil {
		t.Fatalf("create hub: %v", err)
	}
	convID := "conv-retry-preserve"
	if err := convRepo.CreateConversation(&entity.Conversation{ID: convID, AgentID: hub.ID, Title: "retry-preserve", CreatedAt: now, UpdatedAt: now}); err != nil {
		t.Fatalf("create conversation: %v", err)
	}
	requestJSON, err := marshalJobRequest(hub.ID, "parallel", []map[string]string{{"role": "user", "content": "retry"}}, 0)
	if err != nil {
		t.Fatalf("marshal request: %v", err)
	}
	job := &entity.OrchestrationJob{
		ID:             "job-retry-preserve",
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
	if len(tasks) != 3 {
		t.Fatalf("tasks after retry = %#v, want previous attempt trace preserved", tasks)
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

type planningFallbackAIService struct {
	calls     int
	lastInput string
}

func (s *planningFallbackAIService) SendMessage(messages []map[string]string) (string, error) {
	return s.SendMessageContext(context.Background(), messages)
}

func (s *planningFallbackAIService) SendMessageContext(ctx context.Context, messages []map[string]string) (string, error) {
	s.calls++
	var joined strings.Builder
	for _, message := range messages {
		joined.WriteString(message["content"])
		joined.WriteString("\n")
	}
	s.lastInput = joined.String()
	if s.calls <= 2 {
		return "", errors.New("planning unavailable")
	}
	return "direct result", nil
}

func (s *planningFallbackAIService) StreamMessage(messages []map[string]string) (io.ReadCloser, error) {
	return s.StreamMessageContext(context.Background(), messages)
}

func (s *planningFallbackAIService) StreamMessageContext(ctx context.Context, messages []map[string]string) (io.ReadCloser, error) {
	return nil, errors.New("stream unsupported")
}

type recordingAIService struct {
	calls     int
	lastInput string
	reply     string
}

func (s *recordingAIService) SendMessage(messages []map[string]string) (string, error) {
	return s.SendMessageContext(context.Background(), messages)
}

func (s *recordingAIService) SendMessageContext(ctx context.Context, messages []map[string]string) (string, error) {
	s.calls++
	var joined strings.Builder
	for _, message := range messages {
		joined.WriteString(message["content"])
		joined.WriteString("\n")
	}
	s.lastInput = joined.String()
	if s.reply == "" {
		return "ok", nil
	}
	return s.reply, nil
}

func (s *recordingAIService) StreamMessage(messages []map[string]string) (io.ReadCloser, error) {
	return s.StreamMessageContext(context.Background(), messages)
}

func (s *recordingAIService) StreamMessageContext(ctx context.Context, messages []map[string]string) (io.ReadCloser, error) {
	return nil, errors.New("stream unsupported")
}

type providerTimeoutAIService struct{}

func (s providerTimeoutAIService) SendMessage(messages []map[string]string) (string, error) {
	return s.SendMessageContext(context.Background(), messages)
}

func (s providerTimeoutAIService) SendMessageContext(ctx context.Context, messages []map[string]string) (string, error) {
	return "", context.DeadlineExceeded
}

func (s providerTimeoutAIService) StreamMessage(messages []map[string]string) (io.ReadCloser, error) {
	return s.StreamMessageContext(context.Background(), messages)
}

func (s providerTimeoutAIService) StreamMessageContext(ctx context.Context, messages []map[string]string) (io.ReadCloser, error) {
	return nil, errors.New("stream unsupported")
}

func containsAll(value string, parts ...string) bool {
	for _, part := range parts {
		if !strings.Contains(value, part) {
			return false
		}
	}
	return true
}

func messagesToText(messages []map[string]string) string {
	var builder strings.Builder
	for _, message := range messages {
		builder.WriteString(message["role"])
		builder.WriteString("\n")
		builder.WriteString(message["content"])
		builder.WriteString("\n")
	}
	return builder.String()
}

func joinMessageContent(messages []map[string]string) string {
	var builder strings.Builder
	for _, message := range messages {
		builder.WriteString(message["content"])
		builder.WriteString("\n")
	}
	return builder.String()
}
