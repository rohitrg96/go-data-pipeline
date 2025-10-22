package job

import (
	"context"
	"fmt"
	"sync"
	"time"

	"data-pipeline/internal/models"
	"data-pipeline/internal/pipeline"
)

// JobEntry is an in-memory record for a running/completed job.
type JobEntry struct {
	Job      models.Job
	Progress models.Progress
	Errors   []models.RecordError

	cancel context.CancelFunc
	mu     sync.Mutex
}

// JobManager holds active jobs and metadata (in-memory)
type JobManager struct {
	mu   sync.Mutex
	jobs map[string]*JobEntry
}

// NewJobManager creates a new manager
func NewJobManager() *JobManager {
	return &JobManager{
		jobs: make(map[string]*JobEntry),
	}
}

// StartJob starts pipeline in background. timeoutSeconds <=0 means no timeout.
func (m *JobManager) StartJob(inCount, valWorkers, transWorkers int, timeoutSeconds int) (string, error) {
	// generate job id (simple)
	id := fmt.Sprintf("%d", time.Now().UnixNano())

	now := time.Now()
	job := models.Job{
		ID:           id,
		Status:       "running",
		CreatedAt:    now,
		StartedAt:    &now,
		TotalRecords: inCount,
	}

	ctx := context.Background()
	var cancel context.CancelFunc
	if timeoutSeconds > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(timeoutSeconds)*time.Second)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}

	entry := &JobEntry{
		Job:    job,
		Errors: nil,
		cancel: cancel,
	}

	m.mu.Lock()
	m.jobs[id] = entry
	m.mu.Unlock()

	// run pipeline in background
	go func() {
		res, errs, prog := pipeline.StartPipeline(ctx, inCount, valWorkers, transWorkers)

		entry.mu.Lock()
		entry.Progress = prog
		entry.Errors = errs

		// update job status
		now := time.Now()
		entry.Job.FinishedAt = &now
		if ctx.Err() == context.Canceled {
			entry.Job.Status = "cancelled"
		} else if ctx.Err() == context.DeadlineExceeded {
			entry.Job.Status = "timed_out"
		} else {
			entry.Job.Status = "completed"
		}
		entry.mu.Unlock()

		// here you could persist job result / errors to DB
		_ = res
	}()

	return id, nil
}

// CancelJob cancels a running job
func (m *JobManager) CancelJob(id string) error {
	m.mu.Lock()
	entry, ok := m.jobs[id]
	m.mu.Unlock()
	if !ok {
		return fmt.Errorf("job not found")
	}
	// call cancel
	entry.cancel()
	// update status immediately
	entry.mu.Lock()
	entry.Job.Status = "cancelled"
	entry.mu.Unlock()
	return nil
}

// GetJobSnapshot returns current job metadata + progress + errors
func (m *JobManager) GetJobSnapshot(id string) (models.Job, models.Progress, []models.RecordError, error) {
	m.mu.Lock()
	entry, ok := m.jobs[id]
	m.mu.Unlock()
	if !ok {
		return models.Job{}, models.Progress{}, nil, fmt.Errorf("job not found")
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.Job, entry.Progress, append([]models.RecordError(nil), entry.Errors...), nil
}
