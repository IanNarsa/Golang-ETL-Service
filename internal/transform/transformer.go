package transform

import (
	"context"
	"etl-system/internal/models"
	"fmt"
	"log"
	"strings"
	"sync"
)

// Transformer handles the business logic and validation
type Transformer struct {
	NumWorkers int
}

// NewTransformer initializes a new Transformer engine
func NewTransformer(numWorkers int) *Transformer {
	return &Transformer{NumWorkers: numWorkers}
}

// Run starts the worker pool to process transactions.
// It reads from `in`, processes them, and writes valid ones to `out`.
func (t *Transformer) Run(ctx context.Context, in <-chan models.Transaction, out chan<- models.Transaction) {
	var wg sync.WaitGroup

	log.Printf("Starting %d transform workers...", t.NumWorkers)

	for i := 0; i < t.NumWorkers; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case record, ok := <-in:
					if !ok {
						return // Channel closed, exit worker
					}

					// Apply transformation and validation
					transformed, err := t.processRecord(record)
					if err != nil {
						// Fail-safe error handling: Log informative error without crashing
						log.Printf("[Worker %d] Failed to process record ID %s: %v", workerID, record.ID, err)
						continue // skip to next record
					}

					out <- transformed
				}
			}
		}(i)
	}

	// Wait for all workers to finish, then close the output channel
	go func() {
		wg.Wait()
		close(out)
		log.Println("All transform workers finished. Output channel closed.")
	}()
}

// processRecord applies the actual transformation logic
func (t *Transformer) processRecord(record models.Transaction) (models.Transaction, error) {
	// Example Validation: Amount must be positive
	if record.Amount <= 0 {
		return record, fmt.Errorf("invalid amount: %f", record.Amount)
	}

	// Example Transformation: Normalize status to uppercase, ensure no spaces
	record.Status = strings.ToUpper(strings.TrimSpace(record.Status))

	// If everything is fine, return the transformed record
	return record, nil
}
