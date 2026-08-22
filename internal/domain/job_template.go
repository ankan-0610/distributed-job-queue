package domain

import "time"

// JobTemplate stores reusable job configuration.
type JobTemplate struct {
	ID                    string            `json:"id"`
	Name                  string            `json:"name"`
	Description           string            `json:"description"`
	Command               string            `json:"command"`
	DefaultArgs           []string          `json:"default_args"`
	DefaultEnv            map[string]string `json:"default_env"`
	DefaultMaxRetries     int               `json:"default_max_retries"`
	DefaultTimeoutSeconds int               `json:"default_timeout_seconds"`
	CreatedAt             time.Time         `json:"created_at"`
	UpdatedAt             time.Time         `json:"updated_at"`
}

func NewJobTemplate(name, description, command string, defaultArgs []string, defaultEnv map[string]string, maxRetries, timeoutSeconds int) *JobTemplate {
	now := time.Now().UTC()
	return &JobTemplate{
		ID:                    GenerateID("tpl"),
		Name:                  name,
		Description:           description,
		Command:               command,
		DefaultArgs:           append([]string(nil), defaultArgs...),
		DefaultEnv:            CloneStringMap(defaultEnv),
		DefaultMaxRetries:     maxRetries,
		DefaultTimeoutSeconds: timeoutSeconds,
		CreatedAt:             now,
		UpdatedAt:             now,
	}
}
