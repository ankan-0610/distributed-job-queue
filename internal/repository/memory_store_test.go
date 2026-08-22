package repository

import (
	"context"
	"testing"
	"time"

	"gorelay/internal/domain"
)

func TestMemoryStoreCreatesAndTriggersJob(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	tpl := &domain.JobTemplate{
		Name:                  "daily-db-backup",
		Description:           "backup script",
		Command:               "bash",
		DefaultArgs:           []string{"/scripts/backup.sh"},
		DefaultEnv:            map[string]string{"LOG_LEVEL": "info"},
		DefaultMaxRetries:     3,
		DefaultTimeoutSeconds: 600,
	}

	if err := store.CreateTemplate(ctx, tpl); err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}

	job, err := store.TriggerJobFromTemplate(ctx, tpl.ID, map[string]interface{}{
		"override_args":            []interface{}{"/scripts/backup.sh", "--db=analytics"},
		"override_env":             map[string]interface{}{"DB_PORT": "5432"},
		"override_timeout_seconds": 900,
		"execute_at":               time.Now().Add(1 * time.Second).Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("TriggerJobFromTemplate() error = %v", err)
	}

	if got, want := job.TemplateID, tpl.ID; got != want {
		t.Fatalf("TemplateID = %q, want %q", got, want)
	}
	if got, want := job.State, domain.JobStatePending; got != want {
		t.Fatalf("State = %q, want %q", got, want)
	}
	if got, want := job.TimeoutSeconds, 900; got != want {
		t.Fatalf("TimeoutSeconds = %d, want %d", got, want)
	}
}

func TestMemoryStoreDequeueAndAck(t *testing.T) {
	store := NewMemoryStore()
	ctx := context.Background()

	tpl := &domain.JobTemplate{Name: "demo", Command: "echo", DefaultArgs: []string{"hi"}, DefaultTimeoutSeconds: 30}
	if err := store.CreateTemplate(ctx, tpl); err != nil {
		t.Fatalf("CreateTemplate() error = %v", err)
	}

	job, err := store.TriggerJobFromTemplate(ctx, tpl.ID, nil)
	if err != nil {
		t.Fatalf("TriggerJobFromTemplate() error = %v", err)
	}

	claimed, err := store.DequeueJob(ctx, "worker-a", 30*time.Second)
	if err != nil {
		t.Fatalf("DequeueJob() error = %v", err)
	}

	if got, want := claimed.ID, job.ID; got != want {
		t.Fatalf("claimed ID = %q, want %q", got, want)
	}

	if err := store.AckJob(ctx, claimed.ID, "ok", ""); err != nil {
		t.Fatalf("AckJob() error = %v", err)
	}

	updated, err := store.GetJobByID(ctx, claimed.ID)
	if err != nil {
		t.Fatalf("GetJobByID() error = %v", err)
	}
	if got, want := updated.State, domain.JobStateCompleted; got != want {
		t.Fatalf("State = %q, want %q", got, want)
	}
}
