package repository

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"gorelay/internal/domain"
)

// QueueStore describes the contract for queue, job, and template management.
type QueueStore interface {
	CreateTemplate(ctx context.Context, tpl *domain.JobTemplate) error
	GetTemplateByID(ctx context.Context, id string) (*domain.JobTemplate, error)
	ListTemplates(ctx context.Context, limit, offset int) ([]*domain.JobTemplate, int64, error)

	CreateJob(ctx context.Context, job *domain.Job) error
	GetJobByID(ctx context.Context, id string) (*domain.Job, error)
	ListJobs(ctx context.Context, templateID string, state domain.JobState, limit, offset int) ([]*domain.Job, int64, error)
	CancelJob(ctx context.Context, id string) error

	DequeueJob(ctx context.Context, workerID string, visibilityTimeout time.Duration) (*domain.Job, error)
	AckJob(ctx context.Context, jobID, stdout, stderr string) error
	NackJob(ctx context.Context, jobID, errMsg, stdout, stderr string) error

	ListDLQ(ctx context.Context, limit, offset int) ([]*domain.Job, int64, error)
	ReplayDLQ(ctx context.Context, jobID string) error
	ReclaimOrphanedJobs(ctx context.Context) (int64, error)

	TriggerJobFromTemplate(ctx context.Context, templateID string, params map[string]interface{}) (*domain.Job, error)
}

var ErrTemplateNotFound = errors.New("template not found")
var ErrJobNotFound = errors.New("job not found")
var ErrJobNotCancelable = errors.New("job cannot be cancelled")
var ErrNoJobAvailable = errors.New("no job available")

// MemoryStore is an in-memory queue store used to model the design without external services.
type MemoryStore struct {
	templates map[string]*domain.JobTemplate
	jobs      map[string]*domain.Job
	order     []string
	dlq       map[string]*domain.Job
	mu        sync.RWMutex
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		templates: make(map[string]*domain.JobTemplate),
		jobs:      make(map[string]*domain.Job),
		dlq:       make(map[string]*domain.Job),
		order:     make([]string, 0),
	}
}

func (s *MemoryStore) CreateTemplate(ctx context.Context, tpl *domain.JobTemplate) error {
	if tpl == nil {
		return errors.New("template is nil")
	}
	if tpl.ID == "" {
		tpl.ID = domain.GenerateID("tpl")
	}
	if tpl.CreatedAt.IsZero() {
		tpl.CreatedAt = time.Now().UTC()
	}
	tpl.UpdatedAt = time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.templates[tpl.ID] = cloneTemplate(tpl)
	return nil
}

func (s *MemoryStore) GetTemplateByID(ctx context.Context, id string) (*domain.JobTemplate, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	tpl, ok := s.templates[id]
	if !ok {
		return nil, ErrTemplateNotFound
	}
	return cloneTemplate(tpl), nil
}

func (s *MemoryStore) ListTemplates(ctx context.Context, limit, offset int) ([]*domain.JobTemplate, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ids := make([]string, 0, len(s.templates))
	for id := range s.templates {
		ids = append(ids, id)
	}
	sort.Strings(ids)

	total := int64(len(ids))
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 || limit > len(ids) {
		limit = len(ids)
	}
	if offset >= len(ids) {
		return []*domain.JobTemplate{}, total, nil
	}
	end := offset + limit
	if end > len(ids) {
		end = len(ids)
	}

	out := make([]*domain.JobTemplate, 0, end-offset)
	for _, id := range ids[offset:end] {
		out = append(out, cloneTemplate(s.templates[id]))
	}
	return out, total, nil
}

func (s *MemoryStore) CreateJob(ctx context.Context, job *domain.Job) error {
	if job == nil {
		return errors.New("job is nil")
	}
	if job.ID == "" {
		job.ID = domain.GenerateID("job")
	}
	if job.CreatedAt.IsZero() {
		job.CreatedAt = time.Now().UTC()
	}
	job.UpdatedAt = time.Now().UTC()

	s.mu.Lock()
	defer s.mu.Unlock()
	s.jobs[job.ID] = cloneJob(job)
	s.order = append(s.order, job.ID)
	return nil
}

func (s *MemoryStore) GetJobByID(ctx context.Context, id string) (*domain.Job, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	job, ok := s.jobs[id]
	if !ok {
		return nil, ErrJobNotFound
	}
	return cloneJob(job), nil
}

func (s *MemoryStore) ListJobs(ctx context.Context, templateID string, state domain.JobState, limit, offset int) ([]*domain.Job, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	filtered := make([]*domain.Job, 0)
	for _, job := range s.jobs {
		if templateID != "" && job.TemplateID != templateID {
			continue
		}
		if state != "" && job.State != state {
			continue
		}
		filtered = append(filtered, cloneJob(job))
	}
	sort.Slice(filtered, func(i, j int) bool { return filtered[i].CreatedAt.Before(filtered[j].CreatedAt) })

	total := int64(len(filtered))
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 || limit > len(filtered) {
		limit = len(filtered)
	}
	if offset >= len(filtered) {
		return []*domain.Job{}, total, nil
	}
	end := offset + limit
	if end > len(filtered) {
		end = len(filtered)
	}
	return filtered[offset:end], total, nil
}

func (s *MemoryStore) CancelJob(ctx context.Context, id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[id]
	if !ok {
		return ErrJobNotFound
	}
	if job.State != domain.JobStatePending && job.State != domain.JobStateRetrying {
		return ErrJobNotCancelable
	}
	job.State = domain.JobStateCancelled
	job.UpdatedAt = time.Now().UTC()
	return nil
}

func (s *MemoryStore) DequeueJob(ctx context.Context, workerID string, visibilityTimeout time.Duration) (*domain.Job, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if workerID == "" {
		return nil, errors.New("worker_id is required")
	}

	now := time.Now().UTC()
	for _, id := range s.order {
		job := s.jobs[id]
		if job == nil || job.State != domain.JobStatePending {
			continue
		}
		if !job.ExecuteAt.IsZero() && job.ExecuteAt.After(now) {
			continue
		}
		job.State = domain.JobStateProcessing
		job.WorkerID = workerID
		job.ExecutedAt = &now
		job.UpdatedAt = now
		return cloneJob(job), nil
	}
	return nil, ErrNoJobAvailable
}

func (s *MemoryStore) AckJob(ctx context.Context, jobID, stdout, stderr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	now := time.Now().UTC()
	job.State = domain.JobStateCompleted
	job.Stdout = stdout
	job.Stderr = stderr
	job.CompletedAt = &now
	job.UpdatedAt = now
	delete(s.dlq, jobID)
	return nil
}

func (s *MemoryStore) NackJob(ctx context.Context, jobID, errMsg, stdout, stderr string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.jobs[jobID]
	if !ok {
		return ErrJobNotFound
	}
	now := time.Now().UTC()
	job.Stdout = stdout
	job.Stderr = stderr
	job.LastError = errMsg
	if job.CurrentRetry >= job.MaxRetries {
		job.State = domain.JobStateDeadLetter
		job.CompletedAt = &now
		s.dlq[jobID] = cloneJob(job)
	} else {
		job.CurrentRetry++
		job.State = domain.JobStateRetrying
	}
	job.UpdatedAt = now
	return nil
}

func (s *MemoryStore) ListDLQ(ctx context.Context, limit, offset int) ([]*domain.Job, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	jobs := make([]*domain.Job, 0, len(s.dlq))
	for _, job := range s.dlq {
		jobs = append(jobs, cloneJob(job))
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].CreatedAt.Before(jobs[j].CreatedAt) })

	total := int64(len(jobs))
	if offset < 0 {
		offset = 0
	}
	if limit <= 0 || limit > len(jobs) {
		limit = len(jobs)
	}
	if offset >= len(jobs) {
		return []*domain.Job{}, total, nil
	}
	end := offset + limit
	if end > len(jobs) {
		end = len(jobs)
	}
	return jobs[offset:end], total, nil
}

func (s *MemoryStore) ReplayDLQ(ctx context.Context, jobID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	job, ok := s.dlq[jobID]
	if !ok {
		return ErrJobNotFound
	}
	job.State = domain.JobStatePending
	job.CurrentRetry = 0
	job.UpdatedAt = time.Now().UTC()
	delete(s.dlq, jobID)
	s.jobs[jobID] = cloneJob(job)
	return nil
}

func (s *MemoryStore) ReclaimOrphanedJobs(ctx context.Context) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reclaimed := int64(0)
	now := time.Now().UTC()
	for _, job := range s.jobs {
		if job.State == domain.JobStateProcessing && job.ExecutedAt != nil && now.Sub(*job.ExecutedAt) > 30*time.Second {
			job.State = domain.JobStatePending
			job.WorkerID = ""
			job.UpdatedAt = now
			reclaimed++
		}
	}
	return reclaimed, nil
}

func (s *MemoryStore) TriggerJobFromTemplate(ctx context.Context, templateID string, params map[string]interface{}) (*domain.Job, error) {
	tpl, err := s.GetTemplateByID(ctx, templateID)
	if err != nil {
		return nil, err
	}

	overrideArgs := []string{}
	if params != nil {
		if v, ok := params["override_args"].([]interface{}); ok {
			for _, item := range v {
				if str, ok := item.(string); ok {
					overrideArgs = append(overrideArgs, str)
				}
			}
		}
		if v, ok := params["override_args"].([]string); ok {
			overrideArgs = v
		}
	}

	overrideEnv := map[string]string{}
	if params != nil {
		if v, ok := params["override_env"].(map[string]interface{}); ok {
			for k, val := range v {
				if str, ok := val.(string); ok {
					overrideEnv[k] = str
				}
			}
		}
		if v, ok := params["override_env"].(map[string]string); ok {
			overrideEnv = v
		}
	}

	timeoutSeconds := tpl.DefaultTimeoutSeconds
	if params != nil {
		if value, ok := params["override_timeout_seconds"].(float64); ok {
			timeoutSeconds = int(value)
		}
		if value, ok := params["override_timeout_seconds"].(int); ok {
			timeoutSeconds = value
		}
	}

	executeAt := time.Now().UTC()
	if params != nil {
		if value, ok := params["execute_at"].(string); ok {
			if parsed, err := time.Parse(time.RFC3339, value); err == nil {
				executeAt = parsed.UTC()
			}
		}
	}

	job := domain.NewJobFromTemplate(tpl, overrideArgs, overrideEnv, timeoutSeconds, executeAt)
	if err := s.CreateJob(ctx, job); err != nil {
		return nil, err
	}
	return cloneJob(job), nil
}

func cloneTemplate(tpl *domain.JobTemplate) *domain.JobTemplate {
	if tpl == nil {
		return nil
	}
	copyTpl := *tpl
	copyTpl.DefaultArgs = append([]string(nil), tpl.DefaultArgs...)
	copyTpl.DefaultEnv = domain.CloneStringMap(tpl.DefaultEnv)
	return &copyTpl
}

func cloneJob(job *domain.Job) *domain.Job {
	if job == nil {
		return nil
	}
	copyJob := *job
	copyJob.Args = append([]string(nil), job.Args...)
	copyJob.Env = domain.CloneStringMap(job.Env)
	if job.ExecutedAt != nil {
		v := *job.ExecutedAt
		copyJob.ExecutedAt = &v
	}
	if job.CompletedAt != nil {
		v := *job.CompletedAt
		copyJob.CompletedAt = &v
	}
	return &copyJob
}
