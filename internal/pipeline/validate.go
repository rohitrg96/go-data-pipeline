package pipeline

import "data-pipeline/internal/models"

// Validate reads records from in, applies simple validation, and sends valid records to out.
// Invalid records are dropped for now (Phase 7 will collect errors).
func Validate(in <-chan models.Record, out chan<- models.Record) {
	go func() {
		for rec := range in {
			// simple validation example: non-empty Value
			if rec.Value == "" {
				// drop invalid record (later: send to errorCh)
				continue
			}
			out <- rec
		}
		close(out)
	}()
}
