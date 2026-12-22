package engine

import (
	"context"
	"time"

	"progress_watcher/internal/db/models"
	"progress_watcher/internal/secret"

	"gorm.io/gorm"
)

// Principal is the authenticated caller. Scope is "ingest" or "read".
type Principal struct {
	Scope string
}

func (e *Engine) IssueTicket(ctx context.Context, processID *string, ttl time.Duration) (string, time.Time, error) {
	plain, err := secret.NewToken()
	if err != nil {
		return "", time.Time{}, err
	}
	expires := e.now().Add(ttl)
	err = e.tx(ctx, func(tx *gorm.DB) error {
		if processID != nil {
			row, err := findProcess(tx, *processID)
			if err != nil {
				return err
			}
			if row == nil {
				return missing("process was not found")
			}
		}
		return tx.Create(&models.WSTicket{
			TokenHash: secret.Hash(plain),
			ProcessID: processID,
			ExpiresAt: expires,
		}).Error
	})
	return plain, expires, err
}

type Ticket struct {
	ProcessID *string
}

func (e *Engine) ConsumeTicket(ctx context.Context, plain string) (Ticket, error) {
	var ticket Ticket
	err := e.tx(ctx, func(tx *gorm.DB) error {
		var row models.WSTicket
		err := tx.Raw(`
			SELECT id, process_id
			FROM ws_tickets
			WHERE token_hash = ?
			  AND used_at IS NULL
			  AND expires_at > ?
			FOR UPDATE
		`, secret.Hash(plain), e.now()).Scan(&row).Error
		if err != nil {
			return err
		}
		if row.ID == 0 {
			return &Error{Status: 401, Code: "unauthorized", Message: "ticket is invalid"}
		}
		if err := tx.Model(&models.WSTicket{}).Where("id = ?", row.ID).Update("used_at", e.now()).Error; err != nil {
			return err
		}
		ticket = Ticket{ProcessID: row.ProcessID}
		return nil
	})
	return ticket, err
}

func (e *Engine) AncestorIDs(ctx context.Context, processID string) ([]string, error) {
	var ids []string
	err := e.tx(ctx, func(tx *gorm.DB) error {
		row, err := findProcess(tx, processID)
		if err != nil {
			return err
		}
		if row == nil {
			return missing("process was not found")
		}
		current := row
		for i := 0; i < 64 && current.ParentID != nil; i++ {
			parent, err := loadProcess(tx, *current.ParentID)
			if err != nil || parent == nil {
				return err
			}
			ids = append(ids, parent.ProcessID)
			current = parent
		}
		return nil
	})
	return ids, err
}
