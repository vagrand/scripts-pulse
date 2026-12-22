package engine

import (
	"context"
	"log/slog"
	"time"

	"gorm.io/gorm"
)

// ExpireProcesses deletes finished process trees whose ttl has run out. A tree
// has one ttl (see applyTTL), so only roots are examined; the descendants, their
// history events and unused labels go with the root. The time is counted from the
// moment the tree finished: the later of the root's last update and its end_ts.
// An automatically closed tree (auto_done) is counted from the moment of that
// closing. Trees without a ttl are never touched.
func (e *Engine) ExpireProcesses(ctx context.Context) (int64, error) {
	var total int64
	now := e.now().Unix()
	for {
		var removed int64
		err := e.tx(ctx, func(tx *gorm.DB) error {
			var ids []uint
			if err := tx.Raw(`
				SELECT id FROM processes
				WHERE parent_id IS NULL
				  AND ttl_seconds IS NOT NULL
				  AND status IN ('done', 'error', 'auto_done')
				  AND GREATEST(COALESCE(end_ts, 0), EXTRACT(EPOCH FROM updated_at)::BIGINT) + ttl_seconds < ?
				ORDER BY id
				LIMIT 100
			`, now).Scan(&ids).Error; err != nil || len(ids) == 0 {
				return err
			}
			var externalIDs []string
			if err := tx.Raw(`
				WITH RECURSIVE tree AS (
					SELECT id, process_id FROM processes WHERE id IN ?
					UNION ALL
					SELECT p.id, p.process_id FROM processes p JOIN tree t ON p.parent_id = t.id
				)
				SELECT DISTINCT process_id FROM tree
			`, ids).Scan(&externalIDs).Error; err != nil {
				return err
			}
			if err := tx.Exec(`DELETE FROM process_events WHERE process_id IN ?`, externalIDs).Error; err != nil {
				return err
			}
			res := tx.Exec(`DELETE FROM processes WHERE id IN ?`, ids)
			removed = res.RowsAffected
			if res.Error != nil {
				return res.Error
			}
			return tx.Exec(`
				DELETE FROM labels l
				WHERE NOT EXISTS (SELECT 1 FROM process_labels pl WHERE pl.label_id = l.id)
			`).Error
		})
		if err != nil {
			return total, err
		}
		if removed == 0 {
			break
		}
		total += removed
	}
	if total > 0 {
		slog.Info("expired processes removed", "processes", total)
	}
	return total, nil
}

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
	expired, err := e.ExpireProcesses(ctx)
	if err != nil {
		return result, err
	}
	result.Trees += expired
	if result.Events > 0 || result.Trees > 0 || result.Tags > 0 {
		slog.Info("history cleanup", "events", result.Events, "trees", result.Trees, "tags", result.Tags)
	}
	return result, nil
}
