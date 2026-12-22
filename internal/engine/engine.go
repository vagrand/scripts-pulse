package engine

import (
	"context"
	"errors"
	"time"

	"progress_watcher/internal/db/models"

	"gorm.io/gorm"
)

type Engine struct {
	DB  *gorm.DB
	Now func() time.Time
}

func (e *Engine) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

func (e *Engine) tx(ctx context.Context, fn func(tx *gorm.DB) error) error {
	return e.DB.WithContext(ctx).Transaction(fn)
}

func findProcess(tx *gorm.DB, processID string) (*models.Process, error) {
	var row models.Process
	err := tx.Where("process_id = ?", processID).First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func loadProcess(tx *gorm.DB, id uint) (*models.Process, error) {
	var row models.Process
	err := tx.First(&row, id).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func rootID(tx *gorm.DB, id uint) (uint, error) {
	current := id
	for i := 0; i < 64; i++ {
		row, err := loadProcess(tx, current)
		if err != nil || row == nil {
			return 0, err
		}
		if row.ParentID == nil {
			return row.ID, nil
		}
		current = *row.ParentID
	}
	return 0, invalid("process tree is too deep")
}

func loadTree(tx *gorm.DB, root uint) ([]models.Process, error) {
	var rows []models.Process
	err := tx.Raw(`
		WITH RECURSIVE tree AS (
			SELECT id FROM processes WHERE id = ?
			UNION ALL
			SELECT p.id FROM processes p INNER JOIN tree t ON p.parent_id = t.id
		)
		SELECT p.* FROM processes p INNER JOIN tree ON tree.id = p.id
	`, root).Scan(&rows).Error
	return rows, err
}

func loadLabels(tx *gorm.DB, ids []uint) (map[uint][]Label, error) {
	out := map[uint][]Label{}
	if len(ids) == 0 {
		return out, nil
	}
	var rows []struct {
		ProcessID uint
		Name      string
		Value     *string
	}
	err := tx.Raw(`
		SELECT pl.process_id, l.name, l.value
		FROM process_labels pl
		JOIN labels l ON l.id = pl.label_id
		WHERE pl.process_id IN ?
		ORDER BY l.name, l.value
	`, ids).Scan(&rows).Error
	if err != nil {
		return nil, err
	}
	for _, row := range rows {
		out[row.ProcessID] = append(out[row.ProcessID], Label{Name: row.Name, Value: row.Value})
	}
	return out, nil
}

func labelKey(label Label) string {
	value := ""
	if label.Value != nil {
		value = *label.Value
	}
	return label.Name + "\x00" + value
}

func idsOf(rows []models.Process) []uint {
	ids := make([]uint, len(rows))
	for i, row := range rows {
		ids[i] = row.ID
	}
	return ids
}

func createsCycle(tx *gorm.DB, nodeID, parentID uint) (bool, error) {
	current := parentID
	for i := 0; i < 64; i++ {
		if current == nodeID {
			return true, nil
		}
		row, err := loadProcess(tx, current)
		if err != nil || row == nil || row.ParentID == nil {
			return false, err
		}
		current = *row.ParentID
	}
	return true, nil
}
