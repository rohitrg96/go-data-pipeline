package pipeline

import "data-pipeline/internal/models"

// Aggregate consumes transformed records and emits a single Result into out.
// It sends exactly one Result (with Count) and closes out.
func Aggregate(in <-chan models.Record, out chan<- models.Result) {
	go func() {
		count := 0
		for range in {
			count++
		}
		out <- models.Result{Count: count}
		close(out)
	}()
}
