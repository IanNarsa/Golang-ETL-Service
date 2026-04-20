package extract

import (
	"context"
	"etl-system/internal/models"
	"log"
	"time"
)

// Extractor interface defines a standard way to read data from various sources
type Extractor interface {
	Extract(ctx context.Context, out chan<- models.Transaction) error
}

// MockExtractor simulates extracting data from hardcoded arrays
type MockExtractor struct {
}

// NewMockExtractor creates a new MockExtractor
func NewMockExtractor() *MockExtractor {
	return &MockExtractor{}
}

// Extract pushes hardcoded records into the output channel for demo purposes.
func (m *MockExtractor) Extract(ctx context.Context, out chan<- models.Transaction) error {
	
	// Hardcoded dummy data for demo
	// Termasuk skenario sukses, skenario error (Amount <= 0) dan butuh transform (spasi ganda, case tidak rapi)
	demoData := []models.Transaction{
		{ID: "TRX-00001", UserID: 101, Amount: 150.50, Status: " completed ", CreatedAt: time.Now()},
		{ID: "TRX-00002", UserID: 102, Amount: -50.00, Status: "failed", CreatedAt: time.Now()}, // GAGAL: Amount negatif -> Akan ditolak (failsafe)
		{ID: "TRX-00003", UserID: 103, Amount: 300.00, Status: " pending", CreatedAt: time.Now()},
		{ID: "TRX-00004", UserID: 104, Amount: 0.00, Status: "COMPLETED", CreatedAt: time.Now()}, // GAGAL: Amount 0 -> Akan ditolak (failsafe)
		{ID: "TRX-00005", UserID: 105, Amount: 99.99, Status: "  CompletEd  ", CreatedAt: time.Now()},
	}

	log.Printf("Starting extraction of %d hardcoded records for demo...", len(demoData))

	for _, record := range demoData {
		// Respect context cancellation
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		out <- record
	}

	log.Println("Extraction of hardcoded data completed.")
	return nil
}
