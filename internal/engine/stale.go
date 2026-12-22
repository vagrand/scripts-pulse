package engine

import (
	"context"
	"time"

	"progress_watcher/internal/db/models"
	"progress_watcher/internal/tree"

	"gorm.io/gorm"
)

type StaleClose struct {
	Roots   []string
	Updated []NodeChange
}

func touchMessage(tx *gorm.DB, items []item, at time.Time) error {
	ids := map[uint]struct{}{}
	for _, it := range items {
		row, err := findProcess(tx, it.ProcessID)
		if err != nil || row == nil {
			return err
		}
		current := row
		for i := 0; i < 64 && current != nil; i++ {
			ids[current.ID] = struct{}{}
			if current.ParentID == nil {
				break
			}
			current, err = loadProcess(tx, *current.ParentID)
			if err != nil {
				return err
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	list := make([]uint, 0, len(ids))
	for id := range ids {
		list = append(list, id)
	}
	return tx.Model(&models.Process{}).Where("id IN ?", list).Update("updated_at", at).Error
}

// CloseStale finishes in_progress nodes that received no message for ttl.
// A node is closed only when none of its children are still pending or in progress.
func (e *Engine) CloseStale(ctx context.Context, ttl time.Duration) ([]StaleClose, error) {
	if ttl <= 0 {
		return nil, nil
	}
	now := e.now()
	cutoff := now.Add(-ttl)
	var closed []StaleClose
	err := e.tx(ctx, func(tx *gorm.DB) error {
		var rows []models.Process
		if err := tx.Where("status = ? AND updated_at < ?", tree.StatusInProgress, cutoff).
			Order("id").Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		roots := map[uint]struct{}{}
		changed := false
		for _, row := range rows {
			var open int64
			if err := tx.Model(&models.Process{}).
				Where("parent_id = ? AND status IN ?", row.ID, []string{tree.StatusPending, tree.StatusInProgress}).
				Count(&open).Error; err != nil {
				return err
			}
			if open > 0 {
				continue
			}
			end := now.Unix()
			res := tx.Model(&models.Process{}).Where("id = ? AND status = ?", row.ID, tree.StatusInProgress).Updates(map[string]any{
				"status":     tree.StatusAutoDone,
				"end_ts":     end,
				"updated_at": now,
			})
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				continue
			}
			changed = true
			root, err := rootID(tx, row.ID)
			if err != nil {
				return err
			}
			roots[root] = struct{}{}
			labels, err := loadLabels(tx, []uint{row.ID})
			if err != nil {
				return err
			}
			row.Status = tree.StatusAutoDone
			row.EndTs = &end
			ev := eventFromProcess(row, labels[row.ID], now)
			if err := tx.Create(&ev).Error; err != nil {
				return err
			}
		}
		if !changed {
			return nil
		}
		for root := range roots {
			before, err := snapshotTree(tx, root)
			if err != nil {
				return err
			}
			if err := rollupTree(tx, root, now.Unix()); err != nil {
				return err
			}
			after, err := snapshotTree(tx, root)
			if err != nil {
				return err
			}
			for _, change := range diffViews(before, after) {
				ev := eventFromChange(change, now)
				if err := tx.Create(&ev).Error; err != nil {
					return err
				}
			}
			loaded, err := loadProcess(tx, root)
			if err != nil || loaded == nil {
				return err
			}
			closed = append(closed, StaleClose{
				Roots:   []string{loaded.ProcessID},
				Updated: diffViews(before, after),
			})
		}
		return nil
	})
	return closed, err
}
