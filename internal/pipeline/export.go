package pipeline

import (
	"fmt"
	"data-pipeline/internal/models"
)

// Export consumes results and performs export (here: print).
// It runs synchronously in a goroutine started by caller or can be called directly.
func Export(in <-chan models.Result) {
	for res := range in {
		// Replace with DB write or file export later
		fmt.Println("Export result:", res.Count)
	}
}
