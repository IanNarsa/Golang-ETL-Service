package main

import (
	"context"
	"etl-system/internal/config"
	"etl-system/internal/extract"
	"etl-system/internal/load"
	"etl-system/internal/models"
	"etl-system/internal/transform"
	"log"
	"os"
)

func main() {
	// Initialize context
	ctx := context.Background()

	// Configuration
	// In production, load DSN from environment variable
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		// Mock local connection string for demonstration
		log.Println("WARNING: DATABASE_URL not set, using default mock string")
		dsn = "postgres://postgres:password@localhost:5432/etl_db?sslmode=disable"
	}

	// 1. Setup Database Connection
	dbPool, err := config.InitDB(dsn)
	if err != nil {
		log.Printf("Failed to connect to database: %v. Continuing dry-run mode without DB insertion for testing.", err)
		// Usually we'd fatal here. But to make this mock fully runnable, we allow graceful degradation.
	} else {
		defer dbPool.Close()
	}

	// 2. Setup Channels
	// Buffered channels provide a slight buffer to smooth out processing speeds between stages.
	extractChan := make(chan models.Transaction, 500)
	transformChan := make(chan models.Transaction, 500)

	// 3. Initialize components
	extractor := extract.NewMockExtractor() // Initialize the hardcoded demo mock extractor
	transformer := transform.NewTransformer(10) // 10 Concurrent transform workers
	loader := load.NewLoader(dbPool, 10)        // Load in batches of 10

	// 4. Run the ETL Pipeline
	log.Println("--- Starting ETL Pipeline ---")

	// Phase 1: Extract (Run in Goroutine)
	go func() {
		defer close(extractChan) // Ensure channel closes when extraction finishes
		if err := extractor.Extract(ctx, extractChan); err != nil {
			log.Fatalf("Extraction failed: %v", err)
		}
	}()

	// Phase 2: Transform (Run in Goroutine)
	// The transformer will close transformChan when its workers finish
	go transformer.Run(ctx, extractChan, transformChan)

	// Phase 3: Load (Blocking until all channels close and pipeline finishes)
	if dbPool != nil {
		if err := loader.Load(ctx, transformChan); err != nil {
			log.Fatalf("Loading failed: %v", err)
		}
	} else {
		// Dry-Run sink: Print to demonstration console
		log.Println("--- DRY-RUN DEMO OUTPUT (Mocking Insert ke DB) ---")
		loadedCount := 0
		for record := range transformChan {
			loadedCount++
			log.Printf("=> [SUCCESS LOAD] ID: %s | Amount: %.2f | Status: '%s' | UserID: %d", 
				record.ID, record.Amount, record.Status, record.UserID)
		}
		log.Printf("Dry-Run completed. Successfully outputted %d records.", loadedCount)
	}

	log.Println("--- ETL Pipeline Completed ---")
}
