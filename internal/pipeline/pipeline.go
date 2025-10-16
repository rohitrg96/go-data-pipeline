package pipeline

import (
	"context"
	"fmt"
	"sync"
	"time"

	"data-pipeline/internal/models"
)

// StartPipeline runs the end-to-end pipeline with worker pools.
// ctx: context to allow cancellation (cancel from caller).
// inCount is number of mock records produced by Ingest (demo).
// valWorkers, transWorkers set parallelism for validation & transform.
// Returns when entire pipeline finishes or ctx canceled.
func StartPipeline(ctx context.Context, inCount int, valWorkers, transWorkers int) (models.Result, []models.RecordError, models.Progress) {
	// Channels between stages
	recordsCh := make(chan models.Record)
	validatedCh := make(chan models.Record)
	transformedCh := make(chan models.Record)
	resultCh := make(chan models.Result)

	// Side channels
	errorCh := make(chan models.RecordError)
	progressCh := make(chan int) // each worker sends 1 per processed record

	// Error store and progress collector
	var errsMu sync.Mutex
	var errs []models.RecordError

	var progress models.Progress
	progress.StartTime = time.Now()
	progress.Processed = 0
	progress.Pending = inCount

	// Error collector goroutine
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for e := range errorCh {
			errsMu.Lock()
			errs = append(errs, e)
			errsMu.Unlock()
		}
	}()

	// Progress collector goroutine
	wg.Add(1)
	go func() {
		defer wg.Done()
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		start := time.Now()
		for {
			select {
			case <-ctx.Done():
				// update end time and exit
				now := time.Now()
				progress.EndTime = &now
				return
			case p, ok := <-progressCh:
				if !ok {
					// channel closed => pipeline done
					now := time.Now()
					progress.EndTime = &now
					// compute records/sec
					elapsed := time.Since(start).Seconds()
					if elapsed > 0 {
						progress.RecordsPerSec = float64(progress.Processed) / elapsed
					}
					return
				}
				progress.Processed += p
				if inCount > 0 {
					progress.Pending = inCount - progress.Processed
					progress.PercentComplete = (float64(progress.Processed) / float64(inCount)) * 100.0
				}
			case <-ticker.C:
				// periodic: could export metrics; here we just continue
			}
		}
	}()

	// Start producer (Ingest) — writes to recordsCh and closes it
	go func() {
		defer close(recordsCh)
		for i := 1; i <= inCount; i++ {
			select {
			case <-ctx.Done():
				return
			default:
				rec := models.Record{
					ID:    fmt.Sprintf("%d", i),
					Value: fmt.Sprintf("value-%d", i),
				}
				recordsCh <- rec
			}
		}
	}()

	// Validation worker pool (fan-out). Each worker reads from recordsCh and writes to validatedCh.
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
					// Simple validation: Value must not be empty and ID not "3" (simulate error)
					if rec.Value == "" {
						// send error
						select {
						case errorCh <- models.RecordError{
							JobID:    "demo-job",
							RecordID: rec.ID,
							Stage:    "validation",
							Message:  "empty value",
							Timestamp: time.Now(),
						}:
						case <-ctx.Done():
							return
						}
						// skip
						select {
						case progressCh <- 1:
						case <-ctx.Done():
							return
						}
						continue
					}
					// Simulate a business error for ID == "3" to demo errors
					if rec.ID == "3" {
						select {
						case errorCh <- models.RecordError{
							JobID:    "demo-job",
							RecordID: rec.ID,
							Stage:    "validation",
							Message:  "simulated validation failure",
							Timestamp: time.Now(),
						}:
						case <-ctx.Done():
							return
						}
						// still skip sending to validatedCh
						select {
						case progressCh <- 1:
						case <-ctx.Done():
							return
						}
						continue
					}
					// valid
					select {
					case validatedCh <- rec:
					case <-ctx.Done():
						return
					}
				}
			}
		}(i)
	}

	// Close validatedCh after all validation workers finish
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
					// Transform: uppercase value (simulate work)
					rec.Value = fmt.Sprintf("%s:T%d", rec.Value, workerID)
					// send to transformedCh
					select {
					case transformedCh <- rec:
					case <-ctx.Done():
						return
					}
					// report progress
					select {
					case progressCh <- 1:
					case <-ctx.Done():
						return
					}
				}
			}
		}(i)
	}

	// Close transformedCh after transforms done
	go func() {
		transWg.Wait()
		close(transformedCh)
	}()

	// Aggregation goroutine: consumes transformedCh and emits single Result
	go func() {
		defer close(resultCh)
		count := 0
		for {
			select {
			case <-ctx.Done():
				return
			case _, ok := <-transformedCh:
				if !ok {
					// done
					resultCh <- models.Result{Count: count}
					return
				}
				count++
			}
		}
	}()

	// Export: consume results (we'll read result synchronously below)
	var finalResult models.Result
	var resultDone sync.WaitGroup
	resultDone.Add(1)
	go func() {
		defer resultDone.Done()
		for res := range resultCh {
			// Export to console (replace with file/db in later phases)
			fmt.Println("Exporting result:", res.Count)
			finalResult = res
		}
	}()

	// Wait for exporter to finish or context cancel
	// Close side channels when everything is done:
	go func() {
		// Wait for exporter goroutine to finish reading results
		resultDone.Wait()
		// Close side channels so collectors can stop
		close(errorCh)
		close(progressCh)
	}()

	// Wait for collectors to finish
	wg.Wait()

	// finalize progress end time if not already set
	now := time.Now()
	progress.EndTime = &now

	// collect errors snapshot
	errsMu.Lock()
	copiedErrs := make([]models.RecordError, len(errs))
	copy(copiedErrs, errs)
	errsMu.Unlock()

	return finalResult, copiedErrs, progress
}
