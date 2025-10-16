package pipeline

import "data-pipeline/internal/models"

// Ingest pushes records into out channel then closes it.
// It runs synchronously (starts a goroutine inside) so caller just calls Ingest(recordsCh).
func Ingest(out chan<- models.Record) {
	go func() {
		// Example / demo static data - replace with real readers later
		out <- models.Record{ID: "1", Value: "Hello"}
		out <- models.Record{ID: "2", Value: "World"}
		// always close when done producing
		close(out)
	}()
}
