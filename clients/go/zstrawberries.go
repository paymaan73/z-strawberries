// Package zstrawberries is a client for the z-strawberries HTTP API. Standard library only.
package zstrawberries

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"time"
)

// Job is a job as returned by the API.
type Job struct {
	ID        string            `json:"id"`
	Queue     string            `json:"queue"`
	Handler   string            `json:"handler"`
	Payload   map[string]string `json:"payload"`
	Key       *string           `json:"key"`
	Status    string            `json:"status"`
	Attempts  int               `json:"attempts"`
	Progress  int               `json:"progress"`
	ParentID  *string           `json:"parentId"`
	Error     *string           `json:"error"`
	CreatedAt int64             `json:"createdAt"`
	UpdatedAt int64             `json:"updatedAt"`
	RunAt     *int64            `json:"runAt"`
	TimeZone  *string           `json:"timeZone"`
	// ErrorCode is the code of the last failed attempt, like "user_not_found".
	ErrorCode      *string           `json:"errorCode"`
	Checkpoints    map[string]string `json:"checkpoints"` // saved steps; a retry starts after them
	IdempotencyKey *string           `json:"idempotencyKey"`
	Retry          []RetryRule       `json:"retry"`
	Priority       int               `json:"priority"` // 0 to 9
	// Unique is the job's unique key and how long it holds it, if it has one.
	Unique *struct {
		Key           string `json:"key"`
		Scope         string `json:"scope"`
		WindowSeconds *int64 `json:"windowSeconds"`
	} `json:"unique"`
	MaxRuntimeSeconds *int64 `json:"maxRuntimeSeconds"`
	StuckAfterSeconds *int64 `json:"stuckAfterSeconds"`
}

// RetryRule says what happens when an attempt fails with Error (a code, or "*"):
// Action "Retry", "Fail" or "FixThenRetry" (run FollowUp, then try again).
type RetryRule struct {
	Error           string    `json:"error"`
	Action          string    `json:"action,omitempty"`
	MaxAttempts     int       `json:"maxAttempts,omitempty"`
	BackoffMillis   int64     `json:"backoffMillis,omitempty"`
	Backoff         string    `json:"backoff,omitempty"` // "Exponential" (default) or "Fixed"
	FollowUp        *FollowUp `json:"followUp,omitempty"`
	MessageContains string    `json:"messageContains,omitempty"`
}

// FollowUp is a job a retry rule enqueues: a fix, or the next step after giving up.
type FollowUp struct {
	Queue   string            `json:"queue"`
	Handler string            `json:"handler"`
	Payload map[string]string `json:"payload,omitempty"`
}

// SideEffect is one recorded HTTP call or SQL query of a job.
type SideEffect struct {
	Seq        int    `json:"seq"`
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	DurationMs int64  `json:"durationMs"`
	Ok         bool   `json:"ok"`
	Undo       string `json:"undo"`
}

// TimelineEvent is one step in a job's life.
type TimelineEvent struct {
	At      int64  `json:"at"`
	Kind    string `json:"kind"`
	Message string `json:"message"`
}

// JobDetails is a job with its timeline, side effects and children.
type JobDetails struct {
	Job         Job             `json:"job"`
	Timeline    []TimelineEvent `json:"timeline"`
	SideEffects []SideEffect    `json:"sideEffects"`
	Children    []Job           `json:"children"`
}

// EnqueueRequest describes a job to enqueue or schedule. Only Queue and Handler are required.
type EnqueueRequest struct {
	Queue        string            `json:"queue"`
	Handler      string            `json:"handler"`
	Payload      map[string]string `json:"payload,omitempty"`
	Key          string            `json:"key,omitempty"`
	DelaySeconds int64             `json:"delaySeconds,omitempty"`
	RunAt        int64             `json:"runAt,omitempty"` // epoch milliseconds
	EverySeconds int64             `json:"everySeconds,omitempty"`
	Cron         string            `json:"cron,omitempty"`
	RunAtLocal   string            `json:"runAtLocal,omitempty"` // "2026-12-31T09:30" in TimeZone
	TimeZone     string            `json:"timeZone,omitempty"`   // like "Asia/Tehran"; default UTC
	// The same IdempotencyKey again returns the same job; nothing new is enqueued.
	IdempotencyKey string      `json:"idempotencyKey,omitempty"`
	Retry          []RetryRule `json:"retry,omitempty"` // before the queue's own rules
	// 0 to 9, higher starts first; nil is the default, 5.
	Priority *int `json:"priority,omitempty"`
	// No second job with this key while this one holds it; a taken key is a 409 (see
	// IsConflict) whose Error.JobID names the holder.
	UniqueKey         string         `json:"uniqueKey,omitempty"`
	Unique            *UniqueOptions `json:"unique,omitempty"`
	MaxRuntimeSeconds int64          `json:"maxRuntimeSeconds,omitempty"` // all attempts together
	StuckAfterSeconds int64          `json:"stuckAfterSeconds,omitempty"` // no activity this long
}

// UniqueOptions say how long a unique key is held (Scope "Queued", "Active" or "Window"
// with WindowSeconds), build it from payload Fields, and what a taken key does
// (OnConflict "Reject" or "ReturnExisting").
type UniqueOptions struct {
	Fields        []string `json:"fields,omitempty"`
	Scope         string   `json:"scope,omitempty"`
	WindowSeconds int64    `json:"windowSeconds,omitempty"`
	OnConflict    string   `json:"onConflict,omitempty"`
}

// RescheduleRequest is a new time for a scheduled job: one of DelaySeconds (0 is not
// sent; use RunNow), RunAt, RunAtLocal, EverySeconds or Cron, with TimeZone.
type RescheduleRequest struct {
	DelaySeconds int64  `json:"delaySeconds,omitempty"`
	RunAt        int64  `json:"runAt,omitempty"`
	RunAtLocal   string `json:"runAtLocal,omitempty"`
	EverySeconds int64  `json:"everySeconds,omitempty"`
	Cron         string `json:"cron,omitempty"`
	TimeZone     string `json:"timeZone,omitempty"`
}

// Error is any non-2xx answer.
type Error struct {
	Status  int
	Message string
	JobID   string // a 409 for a unique key: the job that holds it
}

func (e *Error) Error() string { return fmt.Sprintf("HTTP %d: %s", e.Status, e.Message) }

// IsUnauthorized, IsNotFound, IsConflict and IsRejected match 401 (missing or wrong API
// key), 404, 409 (e.g. deleting a running job) and 429.
func IsUnauthorized(err error) bool { return hasStatus(err, http.StatusUnauthorized) }
func IsNotFound(err error) bool     { return hasStatus(err, http.StatusNotFound) }
func IsConflict(err error) bool     { return hasStatus(err, http.StatusConflict) }
func IsRejected(err error) bool     { return hasStatus(err, http.StatusTooManyRequests) }

func hasStatus(err error, status int) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == status
}

// Client talks to one z-strawberries server.
type Client struct {
	BaseURL string
	APIKey  string // sent as a Bearer token when set; needed if the server has API keys
	Project string // the project to use (X-Project header); empty means the server's "default"
	HTTP    *http.Client
}

// New returns a client for baseURL, or for $ZSTRAWBERRIES_URL (default http://localhost:8080).
// The API key comes from $ZSTRAWBERRIES_API_KEY; set Client.APIKey to use another one.
func New(baseURL string) *Client {
	if baseURL == "" {
		baseURL = os.Getenv("ZSTRAWBERRIES_URL")
	}
	if baseURL == "" {
		baseURL = "http://localhost:8080"
	}
	return &Client{
		BaseURL: baseURL,
		APIKey:  os.Getenv("ZSTRAWBERRIES_API_KEY"),
		Project: os.Getenv("ZSTRAWBERRIES_PROJECT"),
		HTTP:    &http.Client{Timeout: 30 * time.Second},
	}
}

// ForProject returns a copy of the client that uses another project of the same server.
func (c *Client) ForProject(project string) *Client {
	other := *c
	other.Project = project
	return &other
}

// Enqueue enqueues or schedules a job. It returns after the job is stored on disk.
func (c *Client) Enqueue(ctx context.Context, r EnqueueRequest) (*Job, error) {
	var job Job
	return &job, c.do(ctx, http.MethodPost, "/jobs", r, &job)
}

// Job returns a job with its timeline, side effects and children.
func (c *Client) Job(ctx context.Context, id string) (*JobDetails, error) {
	var d JobDetails
	return &d, c.do(ctx, http.MethodGet, "/jobs/"+id, nil, &d)
}

// Jobs lists the newest jobs. Empty queue or status means no filter.
func (c *Client) Jobs(ctx context.Context, queue, status string, limit int) ([]Job, error) {
	q := url.Values{}
	if queue != "" {
		q.Set("queue", queue)
	}
	if status != "" {
		q.Set("status", status)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	var jobs []Job
	return jobs, c.do(ctx, http.MethodGet, "/jobs?"+q.Encode(), nil, &jobs)
}

// Stop interrupts a running job and reverts its side effects.
func (c *Client) Stop(ctx context.Context, id string) (*Job, error) {
	var job Job
	return &job, c.do(ctx, http.MethodPost, "/jobs/"+id+"/stop", nil, &job)
}

// Kill force kills a running job that does not respond: Failed (code killed) at once, not
// run again; a side effect it had started may still finish.
func (c *Client) Kill(ctx context.Context, id string) (*Job, error) {
	var job Job
	return &job, c.do(ctx, http.MethodPost, "/jobs/"+id+"/kill", nil, &job)
}

// Interrupt interrupts a running job and keeps its side effects.
func (c *Client) Interrupt(ctx context.Context, id string) (*Job, error) {
	var job Job
	return &job, c.do(ctx, http.MethodPost, "/jobs/"+id+"/interrupt", nil, &job)
}

// Reschedule gives a scheduled job a new time. A job that is no longer scheduled is a 409.
func (c *Client) Reschedule(ctx context.Context, id string, r RescheduleRequest) (*Job, error) {
	var job Job
	return &job, c.do(ctx, http.MethodPost, "/jobs/"+id+"/reschedule", r, &job)
}

// RunNow runs a scheduled job now. A recurring job gets one extra run (returned) and
// keeps its schedule.
func (c *Client) RunNow(ctx context.Context, id string) (*Job, error) {
	var job Job
	return &job, c.do(ctx, http.MethodPost, "/jobs/"+id+"/run-now", nil, &job)
}

// Delete deletes a job. A running job is refused with 409 (see IsConflict).
func (c *Client) Delete(ctx context.Context, id string) error {
	return c.do(ctx, http.MethodDelete, "/jobs/"+id, nil, nil)
}

// Publish sends an event to every subscriber of a hub topic and returns their names.
func (c *Client) Publish(ctx context.Context, topic string, payload map[string]string) ([]string, error) {
	var res struct {
		Subscribers []string `json:"subscribers"`
	}
	err := c.do(ctx, http.MethodPost, "/topics/"+topic+"/publish",
		map[string]any{"payload": payload}, &res)
	return res.Subscribers, err
}

// Race starts two jobs; the first to succeed wins and the other is cancelled and reverted.
func (c *Client) Race(ctx context.Context, a, b EnqueueRequest) ([2]Job, error) {
	var res struct{ A, B Job }
	err := c.do(ctx, http.MethodPost, "/races", map[string]any{"a": a, "b": b}, &res)
	return [2]Job{res.A, res.B}, err
}

// Flow creates a parent job that runs after all children succeed.
func (c *Client) Flow(ctx context.Context, parent EnqueueRequest, children []EnqueueRequest) (*Job, []Job, error) {
	var res struct {
		Parent   Job   `json:"parent"`
		Children []Job `json:"children"`
	}
	err := c.do(ctx, http.MethodPost, "/flows",
		map[string]any{"parent": parent, "children": children}, &res)
	return &res.Parent, res.Children, err
}

// Backup returns the whole state, or one queue's (queue != ""), as JSON to keep in a file.
func (c *Client) Backup(ctx context.Context, queue string) (json.RawMessage, error) {
	var raw json.RawMessage
	err := c.do(ctx, http.MethodGet, "/backup"+queryOf("queue", queue), nil, &raw)
	return raw, err
}

// RestoreResult says what a restore did.
type RestoreResult struct {
	Queue       *string `json:"queue"`
	Removed     int     `json:"removed"`
	Jobs        int     `json:"jobs"`
	Events      int     `json:"events"`
	SideEffects int     `json:"sideEffects"`
	Enqueued    int     `json:"enqueued"`
	Scheduled   int     `json:"scheduled"`
	Message     string  `json:"message"`
}

// Restore makes the server, or one queue (queue != ""), exactly as in a backup from Backup.
func (c *Client) Restore(ctx context.Context, backup json.RawMessage, queue string) (*RestoreResult, error) {
	var res RestoreResult
	err := c.do(ctx, http.MethodPost, "/restore"+queryOf("queue", queue), backup, &res)
	return &res, err
}

func queryOf(name, value string) string {
	if value == "" {
		return ""
	}
	return "?" + url.Values{name: {value}}.Encode()
}

func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	var reader *bytes.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return err
		}
		reader = bytes.NewReader(data)
	} else {
		reader = bytes.NewReader(nil)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.BaseURL+path, reader)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.APIKey)
	}
	if c.Project != "" {
		req.Header.Set("X-Project", c.Project)
	}
	res, err := c.HTTP.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		var e struct {
			Message string `json:"message"`
			JobID   string `json:"jobId"`
		}
		_ = json.NewDecoder(res.Body).Decode(&e)
		return &Error{Status: res.StatusCode, Message: e.Message, JobID: e.JobID}
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(res.Body).Decode(out)
}
