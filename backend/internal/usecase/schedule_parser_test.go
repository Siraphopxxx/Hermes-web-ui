package usecase

import (
	"testing"
	"time"
)

func TestNextScheduledTimeDailyCron(t *testing.T) {
	now := time.Date(2026, 5, 31, 7, 59, 0, 0, time.UTC)
	next, err := nextScheduledTime(now, "cron", "0 8 * * *", 0, "UTC")
	if err != nil {
		t.Fatalf("nextScheduledTime returned error: %v", err)
	}
	expected := time.Date(2026, 5, 31, 8, 0, 0, 0, time.UTC)
	if !next.Equal(expected) {
		t.Fatalf("expected %s, got %s", expected, next)
	}
}

func TestNextScheduledTimeInterval(t *testing.T) {
	now := time.Date(2026, 5, 31, 8, 0, 0, 0, time.UTC)
	next, err := nextScheduledTime(now, "interval", "", 60, "UTC")
	if err != nil {
		t.Fatalf("nextScheduledTime returned error: %v", err)
	}
	expected := now.Add(time.Minute)
	if !next.Equal(expected) {
		t.Fatalf("expected %s, got %s", expected, next)
	}
}

func TestParseCronScheduleRejectsInvalidExpression(t *testing.T) {
	if _, err := parseCronSchedule("0 8 * *"); err == nil {
		t.Fatal("expected invalid cron expression error")
	}
}
