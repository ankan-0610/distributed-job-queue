package domain

import (
	"fmt"
	"time"
)

// JobState is the lifecycle state for a job execution.
type JobState string

const (
	JobStatePending    JobState = "PENDING"
	JobStateProcessing JobState = "PROCESSING"
	JobStateRetrying   JobState = "RETRYING"
	JobStateCompleted  JobState = "COMPLETED"
	JobStateDeadLetter JobState = "DEAD_LETTER"
	JobStateCancelled  JobState = "CANCELLED"
)

// Job represents a specific runtime execution instance created from a template.
type Job struct {
	ID             string            `json:"id"`
	TemplateID     string            `json:"template_id"`
	Command        string            `json:"command"`
	Args           []string          `json:"args"`
	Env            map[string]string `json:"env"`
	State          JobState          `json:"state"`
	MaxRetries     int               `json:"max_retries"`
	CurrentRetry   int               `json:"current_retry"`
	TimeoutSeconds int               `json:"timeout_seconds"`
	LastError      string            `json:"last_error"`
	Stdout         string            `json:"stdout"`
	Stderr         string            `json:"stderr"`
	WorkerID       string            `json:"worker_id"`
	ExecuteAt      time.Time         `json:"execute_at"`
	ExecutedAt     *time.Time        `json:"executed_at,omitempty"`
	CompletedAt    *time.Time        `json:"completed_at,omitempty"`
	CreatedAt      time.Time         `json:"created_at"`
	UpdatedAt      time.Time         `json:"updated_at"`
}

func NewJobFromTemplate(tpl *JobTemplate, overrideArgs []string, overrideEnv map[string]string, timeoutSeconds int, executeAt time.Time) *Job {
	if tpl == nil {
		return nil
	}

	args := append([]string(nil), tpl.DefaultArgs...)
	if len(overrideArgs) > 0 {
		args = append([]string(nil), overrideArgs...)
	}

	env := make(map[string]string, len(tpl.DefaultEnv))
	for k, v := range tpl.DefaultEnv {
		env[k] = v
	}
	for k, v := range overrideEnv {
		env[k] = v
	}

	if timeoutSeconds == 0 {
		timeoutSeconds = tpl.DefaultTimeoutSeconds
	}

	now := time.Now().UTC()
	return &Job{
		ID:             GenerateID("job"),
		TemplateID:     tpl.ID,
		Command:        tpl.Command,
		Args:           args,
		Env:            env,
		State:          JobStatePending,
		MaxRetries:     tpl.DefaultMaxRetries,
		CurrentRetry:   0,
		TimeoutSeconds: timeoutSeconds,
		ExecuteAt:      executeAt,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
}

func (j *Job) IsTerminal() bool {
	return j.State == JobStateCompleted || j.State == JobStateDeadLetter || j.State == JobStateCancelled
}

func (j *Job) CanRetry() bool {
	return j.State == JobStateRetrying || (j.CurrentRetry < j.MaxRetries && j.State == JobStateProcessing)
}

func (j *Job) MarkProcessing(workerID string, now time.Time) {
	j.State = JobStateProcessing
	j.WorkerID = workerID
	j.ExecutedAt = &now
	j.UpdatedAt = now
}

func (j *Job) MarkRetrying(now time.Time, errMsg string) {
	j.State = JobStateRetrying
	j.CurrentRetry++
	j.LastError = errMsg
	j.UpdatedAt = now
}

func (j *Job) MarkCompleted(now time.Time, stdout, stderr string) {
	j.State = JobStateCompleted
	j.Stdout = stdout
	j.Stderr = stderr
	j.CompletedAt = &now
	j.UpdatedAt = now
}

func (j *Job) MarkDeadLetter(now time.Time, errMsg string) {
	j.State = JobStateDeadLetter
	j.LastError = errMsg
	j.CompletedAt = &now
	j.UpdatedAt = now
}

func (j *Job) MarkCancelled(now time.Time) {
	j.State = JobStateCancelled
	j.UpdatedAt = now
	if j.CompletedAt == nil {
		j.CompletedAt = &now
	}
}

func GenerateID(prefix string) string {
	return fmt.Sprintf("%s_%d", prefix, time.Now().UnixNano())
}

func CloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}
