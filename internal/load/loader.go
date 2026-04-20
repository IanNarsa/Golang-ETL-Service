package load

import (
	"context"
	"etl-system/internal/models"
	"log"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Loader handles bulk loading into PostgreSQL.
type Loader struct {
	DB        *pgxpool.Pool
	BatchSize int
}

// NewLoader initializes a Loader.
func NewLoader(db *pgxpool.Pool, batchSize int) *Loader {
	return &Loader{DB: db, BatchSize: batchSize}
}

// Load consumes the `in` channel and inserts batches into the DB.
func (l *Loader) Load(ctx context.Context, in <-chan models.Transaction) error {
	batch := &pgx.Batch{}
	recordCount := 0
	totalLoaded := 0

	query := `
		INSERT INTO transactions (id, user_id, amount, status, created_at)
		VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (id) DO UPDATE SET
			user_id = EXCLUDED.user_id,
			amount = EXCLUDED.amount,
			status = EXCLUDED.status,
			created_at = EXCLUDED.created_at,
			processed_at = CURRENT_TIMESTAMP
	`

	for record := range in {
		// Queue the insert operation
		batch.Queue(query, record.ID, record.UserID, record.Amount, record.Status, record.CreatedAt)
		recordCount++

		// If we reach the batch size, execute the batch
		if recordCount >= l.BatchSize {
			if err := l.executeBatch(ctx, batch, recordCount); err != nil {
				return err
			}
			totalLoaded += recordCount
			recordCount = 0
			batch = &pgx.Batch{} // Reset batch to prevent memory leaks
		}
	}

	// Load any remaining records
	if recordCount > 0 {
		if err := l.executeBatch(ctx, batch, recordCount); err != nil {
			return err
		}
		totalLoaded += recordCount
	}

	log.Printf("Load completed successfully. Total records loaded/upserted: %d", totalLoaded)
	return nil
}

// executeBatch executes the pgx Batch transaction
func (l *Loader) executeBatch(ctx context.Context, batch *pgx.Batch, count int) error {
	log.Printf("Executing batch insert for %d records...", count)
	
	br := l.DB.SendBatch(ctx, batch)
	defer br.Close()

	// Need to read and check the err for each queued query in the batch
	for i := 0; i < count; i++ {
		_, err := br.Exec()
		if err != nil {
			// In production, we might want to log the failed row and continue (fail-safe) or halt.
			// Since we use upsert, most errors would be fatal connection/schema issues.
			log.Printf("Error executing batch item: %v", err)
			return err
		}
	}

	return nil
}
