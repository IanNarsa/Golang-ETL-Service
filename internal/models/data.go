package models

import (
	"time"
)

// Transaction represents the generic data model for this ETL project.
// In a real scenario, this matches the schema of the source data.
type Transaction struct {
	ID        string
	UserID    int
	Amount    float64
	Status    string
	CreatedAt time.Time
}

// Result wrapper for the transformation phase
type TransformationResult struct {
	Record Transaction
	Err    error
}
