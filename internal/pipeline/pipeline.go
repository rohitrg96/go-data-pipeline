package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"

	"data-pipeline/internal/models"
)

// StartPipeline runs the end-to-end pipeline and returns final result, a copy of errors and last progress snapshot.
// It fully respects ctx: if ctx is canceled or timed out, the pipeline will stop early and return current snapshot.
func StartPipeline(ctx context.Context, inCount int, valWorkers, transWorkers int) (models.Result, []models.RecordError, models.Progress) {
	// channels
	recordsCh := make(chan models.Record)
	validatedCh := make(chan models.Record)
	transformedCh := make(chan models.Record)
	resultCh := make(chan models.Result)

	// side channels
	errorCh := make(chan models.RecordError, 100)
	progressCh := make(chan int, 100)

	// error collector
	var errsMu sync.Mutex
	var errs []models.RecordError

	// progress collector
	var progress models.Progress
	progress.StartTime = time.Now()
	progress.Processed = 0
	progress.Pending = inCount

	// error collector goroutine
	var collWg sync.WaitGroup
	collWg.Add(1)
	go func() {
		defer collWg.Done()
		for e := range errorCh {
			errsMu.Lock()
			errs = append(errs, e)
			errsMu.Unlock()
		}
	}()

	// progress collector goroutine
	collWg.Add(1)
	go func() {
		defer collWg.Done()
		start := time.Now()
		for p := range progressCh {
			progress.Processed += p
			if inCount > 0 {
				progress.Pending = inCount - progress.Processed
				progress.PercentComplete = (float64(progress.Processed) / float64(inCount)) * 100.0
			}
			// recompute records/sec periodically (simple)
			elapsed := time.Since(start).Seconds()
			if elapsed > 0 {
				progress.RecordsPerSec = float64(progress.Processed) / elapsed
			}
		}
		now := time.Now()
		progress.EndTime = &now
	}()

	// Producer (ingest)
	go func() {
		defer close(recordsCh)
		for i := 1; i <= inCount; i++ {
			select {
			case <-ctx.Done():
				return
			default:
			}
			rec := models.Record{
				ID:    fmt.Sprintf("%d", i),
				Value: fmt.Sprintf("value-%d", i),
			}
			select {
			case recordsCh <- rec:
			case <-ctx.Done():
				return
			}
		}
	}()

	// Validation worker pool
	var valWg sync.WaitGroup
	valWg.Add(valWorkers)
	for i := 0; i < valWorkers; i++ {
		go func(workerID int) {
			defer valWg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case rec, ok := <-recordsCh:
					if !ok {
						return
					}
					// Example validation: simulate an error for id == "3"
					if rec.Value == "" {
						select {
						case errorCh <- models.RecordError{
							JobID:     "job",
							RecordID:  rec.ID,
							Stage:     "validation",
							Message:   "empty value",
							Timestamp: time.Now(),
						}:
						case <-ctx.Done():
						}
						select {
						case progressCh <- 1:
						case <-ctx.Done():
						}
						continue
					}
					if rec.ID == "3" {
						select {
						case errorCh <- models.RecordError{
							JobID:     "job",
							RecordID:  rec.ID,
							Stage:     "validation",
							Message:   "simulated validation failure",
							Timestamp: time.Now(),
						}:
						case <-ctx.Done():
						}
						select {
						case progressCh <- 1:
						case <-ctx.Done():
						}
						continue
					}
					// valid
					select {
					case <-ctx.Done():
						return
					case validatedCh <- rec:
					}
				}
			}
		}(i)
	}

	// Close validatedCh when all validators are done
	go func() {
		valWg.Wait()
		close(validatedCh)
	}()

	// Transform worker pool
	var transWg sync.WaitGroup
	transWg.Add(transWorkers)
	for i := 0; i < transWorkers; i++ {
		go func(workerID int) {
			defer transWg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case rec, ok := <-validatedCh:
					if !ok {
						return
					}
					// simple transform
					rec.Value = fmt.Sprintf("%s:T%d", rec.Value, workerID)
					select {
					case <-ctx.Done():
						return
					case transformedCh <- rec:
					}
					select {
					case progressCh <- 1:
					case <-ctx.Done():
						return
					}
				}
			}
		}(i)
	}

	// Close transformedCh when transforms finish
	go func() {
		transWg.Wait()
		close(transformedCh)
	}()

	// Aggregation
	go func() {
		defer close(resultCh)
		count := 0
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-transformedCh:
				if !ok {
					// emit final result
					resultCh <- models.Result{Count: count}
					return
				}
				count++
			}
		}
	}()

	// Export (consume results)
	var finalResult models.Result
	var exportWg sync.WaitGroup
	exportWg.Add(1)
	go func() {
		defer exportWg.Done()
		for res := range resultCh {
			// example export: print
			fmt.Println("Exporting result:", res.Count)
			finalResult = res
		}
	}()

	// Wait for exporter to finish or ctx cancellation
	exportWg.Wait()

	// close side channels and wait for collectors
	close(errorCh)
	close(progressCh)
	collWg.Wait()

	// snapshot errors/progress
	errsMu.Lock()
	copied := make([]models.RecordError, len(errs))
	copy(copied, errs)
	errsMu.Unlock()

	return finalResult, copied, progress
}
