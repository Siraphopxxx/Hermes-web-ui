package usecase

import (
	"strings"
	"testing"

	"hermes-backend/internal/domain/entity"
)

func TestScheduledEmailBodyRewritesArtifactDownloadLinks(t *testing.T) {
	job := entity.ScheduledJob{
		ID:   "job-1",
		Name: "Daily report",
	}
	result := strings.Join([]string{
		"Old tunnel: https://old-tunnel.trycloudflare.com/api/artifacts/artifact-1/download",
		"Relative: /api/artifacts/artifact-2/download?download=1",
	}, "\n")

	body := scheduledEmailBody(job, result, "orch-1", "conv-1", "https://current-tunnel.trycloudflare.com/")

	if strings.Contains(body, "old-tunnel.trycloudflare.com") {
		t.Fatalf("old artifact host was not rewritten:\n%s", body)
	}
	if !strings.Contains(body, "https://current-tunnel.trycloudflare.com/api/artifacts/artifact-1/download") {
		t.Fatalf("absolute artifact link was not rewritten:\n%s", body)
	}
	if !strings.Contains(body, "https://current-tunnel.trycloudflare.com/api/artifacts/artifact-2/download?download=1") {
		t.Fatalf("relative artifact link was not expanded:\n%s", body)
	}
}

func TestScheduledEmailBodyLeavesLinksWhenPublicBaseURLMissing(t *testing.T) {
	job := entity.ScheduledJob{
		ID:   "job-1",
		Name: "Daily report",
	}
	result := "Download: /api/artifacts/artifact-1/download"

	body := scheduledEmailBody(job, result, "orch-1", "conv-1", "")

	if !strings.Contains(body, result) {
		t.Fatalf("link changed without public base URL:\n%s", body)
	}
}
