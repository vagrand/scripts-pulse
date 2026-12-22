package repository

import (
	"context"

	"gorm.io/gorm"
)

// Ping checks that the shared PostgreSQL connection answers.
// Process, token and event writes stay in internal/engine so one request
// remains one transaction.
func Ping(ctx context.Context, db *gorm.DB) error {
	sqlDB, err := db.DB()
	if err != nil {
		return err
	}
	return sqlDB.PingContext(ctx)
}
