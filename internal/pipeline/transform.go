package pipeline

import (
	"strings"
	"data-pipeline/internal/models"
)

// Transform reads validated records, transforms them and sends to out.
func Transform(in <-chan models.Record, out chan<- models.Record) {
	go func() {
		for rec := range in {
			// example transformation: uppercase
			rec.Value = strings.ToUpper(rec.Value)
			out <- rec
		}
		close(out)
	}()
}
