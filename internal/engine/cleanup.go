package engine

import (
	"context"
	"log/slog"
	"time"
)

type CleanupResult struct {
	Events int64
	Trees  int64
	Tags   int64
}

func (e *Engine) Cleanup(ctx context.Context, eventTTL, treeTTL time.Duration) (CleanupResult, error) {
	var result CleanupResult
	now := e.now()
	if eventTTL > 0 {
		cutoff := now.Add(-eventTTL)
		for {
			res := e.DB.WithContext(ctx).Exec(`
				DELETE FROM process_events
				WHERE id IN (
					SELECT id FROM process_events
					WHERE received_at < ?
					ORDER BY id
					LIMIT 500
				)
			`, cutoff)
			if res.Error != nil {
				return result, res.Error
			}
			result.Events += res.RowsAffected
			if res.RowsAffected == 0 {
				break
			}
		}
	}
	if treeTTL > 0 {
		cutoff := now.Add(-treeTTL).Unix()
		for {
			var ids []uint
			err := e.DB.WithContext(ctx).Raw(`
				SELECT id FROM processes
				WHERE parent_id IS NULL
				  AND status IN ('done', 'error', 'auto_done')
				  AND end_ts IS NOT NULL
				  AND end_ts < ?
				ORDER BY id
				LIMIT 100
			`, cutoff).Scan(&ids).Error
			if err != nil {
				return result, err
			}
			if len(ids) == 0 {
				break
			}
			res := e.DB.WithContext(ctx).Exec(`DELETE FROM processes WHERE id IN ?`, ids)
			if res.Error != nil {
				return result, res.Error
			}
			result.Trees += res.RowsAffected
		}
		res := e.DB.WithContext(ctx).Exec(`
			DELETE FROM labels l
			WHERE NOT EXISTS (SELECT 1 FROM process_labels pl WHERE pl.label_id = l.id)
		`)
		if res.Error != nil {
			return result, res.Error
		}
		result.Tags += res.RowsAffected
	}
	if result.Events > 0 || result.Trees > 0 || result.Tags > 0 {
		slog.Info("history cleanup", "events", result.Events, "trees", result.Trees, "tags", result.Tags)
	}
	return result, nil
}
