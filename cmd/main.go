package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"data-pipeline/internal/pipeline"
)

func main() {
	// allow ctrl-c to cancel pipeline
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// listen for OS signals to cancel
	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-sigs
		fmt.Println("\nSignal received: cancelling pipeline...")
		cancel()
	}()

	// Pipeline parameters
	inCount := 10
	validateWorkers := 3
	transformWorkers := 3

	fmt.Println("Starting pipeline...")
	start := time.Now()
	res, errs, prog := pipeline.StartPipeline(ctx, inCount, validateWorkers, transformWorkers)
	duration := time.Since(start)

	fmt.Println("Pipeline finished.")
	fmt.Printf("Duration: %s\n", duration)
	fmt.Printf("Result: %+v\n", res)
	fmt.Printf("Progress: processed=%d pending=%d percent=%.2f errors=%d\n", prog.Processed, prog.Pending, prog.PercentComplete, len(errs))
	if len(errs) > 0 {
		fmt.Println("Errors:")
		for _, e := range errs {
			fmt.Printf(" - id=%s stage=%s msg=%s\n", e.RecordID, e.Stage, e.Message)
		}
	}
}
