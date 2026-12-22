package engine

import (
	"context"
	"strings"

	"progress_watcher/internal/db/models"

	"gorm.io/gorm"
)

type Label struct {
	Name  string  `json:"name"`
	Value *string `json:"value"`
}

type ListQuery struct {
	Status          string
	Labels          []Label
	Title           string
	ProcessID       string
	ParentProcessID string
	Error           string
	From            *int64
	To              *int64
	Sort            string
	Order           string
	Page            int
	Limit           int
}

type Page struct {
	Page       int `json:"page"`
	Limit      int `json:"limit"`
	Total      int `json:"total"`
	TotalPages int `json:"totalPages"`
}

type ProcessView struct {
	ProcessID       string          `json:"processId"`
	ParentProcessID *string         `json:"parentProcessId,omitempty"`
	Status          string          `json:"status"`
	Title           string          `json:"title"`
	ActionTitle     string          `json:"actionTitle"`
	Progress        float64         `json:"progress"`
	StartTs         int64           `json:"startTs"`
	EndTs           *int64          `json:"endTs"`
	ErrorMessage    *string         `json:"errorMessage"`
	Labels          []Label         `json:"labels"`
	Counters        models.Counters `json:"counters"`
	TTL             *int64          `json:"ttl"`
	HasSubprocesses bool            `json:"hasSubprocesses"`
	Children        []ProcessView   `json:"children,omitempty"`
}

type ListResult struct {
	Processes  []ProcessView `json:"processes"`
	Pagination Page          `json:"pagination"`
}

type EventView struct {
	ReceivedAt   string  `json:"receivedAt"`
	Status       string  `json:"status"`
	Progress     float64 `json:"progress"`
	ErrorMessage *string `json:"errorMessage"`
}

type EventPage struct {
	Events     []EventView `json:"events"`
	Pagination Page        `json:"pagination"`
}

func (e *Engine) List(ctx context.Context, q ListQuery) (ListResult, error) {
	if q.Page < 1 {
		q.Page = 1
	}
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Limit < 1 || q.Limit > 500 {
		return ListResult{}, invalid("limit must be from 1 to 500")
	}
	var result ListResult
	err := e.tx(ctx, func(tx *gorm.DB) error {
		query := tx.Model(&models.Process{})
		rootsOnly := q.ProcessID == "" && q.ParentProcessID == ""
		if q.ParentProcessID != "" {
			parent, err := findProcess(tx, q.ParentProcessID)
			if err != nil {
				return err
			}
			if parent == nil {
				return missing("process was not found")
			}
			query = query.Where("processes.parent_id = ?", parent.ID)
		} else if rootsOnly {
			query = query.Where("processes.parent_id IS NULL")
		}
		if q.ProcessID != "" {
			query = query.Where("processes.process_id = ?", q.ProcessID)
		}
		if q.Status == "finished" {
			query = query.Where("processes.status IN ?", []string{"done", "error", "auto_done"})
		} else if q.Status != "" {
			query = query.Where("processes.status = ?", q.Status)
		}
		if q.Title != "" {
			query = query.Where("processes.title ILIKE ? ESCAPE '\\'", like(q.Title))
		}
		if q.Error != "" {
			query = query.Where("processes.error_message ILIKE ? ESCAPE '\\'", like(q.Error))
		}
		if q.From != nil {
			query = query.Where("processes.start_ts >= ?", *q.From)
		}
		if q.To != nil {
			query = query.Where("processes.start_ts <= ?", *q.To)
		}
		for i, label := range q.Labels {
			alias := "pl" + itoa(i)
			labelAlias := "lb" + itoa(i)
			query = query.Joins("JOIN process_labels "+alias+" ON "+alias+".process_id = processes.id").
				Joins("JOIN labels "+labelAlias+" ON "+labelAlias+".id = "+alias+".label_id").
				Where(labelAlias+".name = ?", label.Name)
			if label.Value == nil {
				query = query.Where(labelAlias + ".value IS NULL")
			} else {
				query = query.Where(labelAlias+".value = ?", *label.Value)
			}
		}
		var total int64
		if err := query.Count(&total).Error; err != nil {
			return err
		}
		var rows []models.Process
		err := query.Order(listOrder(q)).
			Limit(q.Limit).
			Offset((q.Page - 1) * q.Limit).
			Find(&rows).Error
		if err != nil {
			return err
		}
		views, err := present(tx, rows, false, 0)
		if err != nil {
			return err
		}
		pages := 0
		if total > 0 {
			pages = int((total + int64(q.Limit) - 1) / int64(q.Limit))
		}
		result = ListResult{
			Processes: views,
			Pagination: Page{
				Page: q.Page, Limit: q.Limit, Total: int(total), TotalPages: pages,
			},
		}
		return nil
	})
	return result, err
}

func (e *Engine) Get(ctx context.Context, processID string, tree bool) (ProcessView, error) {
	var view ProcessView
	err := e.tx(ctx, func(tx *gorm.DB) error {
		row, err := findProcess(tx, processID)
		if err != nil {
			return err
		}
		if row == nil {
			return missing("process was not found")
		}
		views, err := present(tx, []models.Process{*row}, tree, 8)
		if err != nil {
			return err
		}
		view = views[0]
		return nil
	})
	return view, err
}

func (e *Engine) Events(ctx context.Context, processID string, page, limit int) (EventPage, error) {
	if page < 1 {
		page = 1
	}
	if limit == 0 {
		limit = 100
	}
	if limit < 1 || limit > 500 {
		return EventPage{}, invalid("limit must be from 1 to 500")
	}
	var result EventPage
	err := e.tx(ctx, func(tx *gorm.DB) error {
		row, err := findProcess(tx, processID)
		if err != nil {
			return err
		}
		if row == nil {
			return missing("process was not found")
		}
		base := tx.Model(&models.ProcessEvent{}).Where("process_id = ?", processID)
		var total int64
		if err := base.Count(&total).Error; err != nil {
			return err
		}
		var rows []models.ProcessEvent
		if err := base.Order("received_at DESC, id DESC").Limit(limit).Offset((page - 1) * limit).Find(&rows).Error; err != nil {
			return err
		}
		events := make([]EventView, len(rows))
		for i, row := range rows {
			events[i] = EventView{
				ReceivedAt:   row.ReceivedAt.UTC().Format(timeRFC3339),
				Status:       row.Status,
				Progress:     row.Progress,
				ErrorMessage: row.ErrorMessage,
			}
		}
		pages := 0
		if total > 0 {
			pages = int((total + int64(limit) - 1) / int64(limit))
		}
		result = EventPage{Events: events, Pagination: Page{Page: page, Limit: limit, Total: int(total), TotalPages: pages}}
		return nil
	})
	return result, err
}

const timeRFC3339 = "2006-01-02T15:04:05Z07:00"

func (e *Engine) Delete(ctx context.Context, processID string) ([]NodeChange, error) {
	var updated []NodeChange
	err := e.tx(ctx, func(tx *gorm.DB) error {
		row, err := findProcess(tx, processID)
		if err != nil {
			return err
		}
		if row == nil {
			return missing("process was not found")
		}
		var parentID *uint
		var parentExt string
		if row.ParentID != nil {
			parentID = row.ParentID
			parent, err := loadProcess(tx, *row.ParentID)
			if err != nil {
				return err
			}
			if parent != nil {
				parentExt = parent.ProcessID
			}
		}
		before := map[uint]view{}
		if parentID != nil {
			root, err := rootID(tx, *parentID)
			if err != nil {
				return err
			}
			before, err = snapshotTree(tx, root)
			if err != nil {
				return err
			}
		}
		if err := tx.Delete(&models.Process{}, row.ID).Error; err != nil {
			return err
		}
		received := e.now()
		ev := models.ProcessEvent{
			ProcessID:  processID,
			ReceivedAt: received,
			Status:     row.Status,
			Progress:   row.Progress,
			Snapshot:   models.JSONB{"deleted": true, "processId": processID},
		}
		if err := tx.Create(&ev).Error; err != nil {
			return err
		}
		if parentID == nil {
			return nil
		}
		now := e.now().Unix()
		root, err := rootID(tx, *parentID)
		if err != nil {
			return err
		}
		if err := rollupTree(tx, root, now); err != nil {
			return err
		}
		after, err := snapshotTree(tx, root)
		if err != nil {
			return err
		}
		updated = diffViews(before, after)
		for _, change := range updated {
			ev := eventFromChange(change, received)
			if err := tx.Create(&ev).Error; err != nil {
				return err
			}
		}
		_ = parentExt
		return nil
	})
	return updated, err
}

func (e *Engine) Labels(ctx context.Context, q string) ([]Label, error) {
	labels := []Label{}
	query := e.DB.WithContext(ctx).Model(&models.Label{}).
		Joins("JOIN process_labels pl ON pl.label_id = labels.id").
		Joins("JOIN processes ON processes.id = pl.process_id").
		Group("labels.id").
		Order("labels.name, labels.value").
		Limit(50)
	if q != "" {
		like := like(q)
		query = query.Where("labels.name ILIKE ? ESCAPE '\\' OR labels.value ILIKE ? ESCAPE '\\'", like, like)
	}
	var rows []models.Label
	if err := query.Find(&rows).Error; err != nil {
		return nil, err
	}
	for _, row := range rows {
		labels = append(labels, Label{Name: row.Name, Value: row.Value})
	}
	return labels, nil
}

func listOrder(q ListQuery) string {
	column := "processes.start_ts"
	if q.Sort == "endTs" {
		column = "processes.end_ts"
	}
	direction := "DESC"
	if q.Order == "asc" {
		direction = "ASC"
	}
	return column + " " + direction + " NULLS LAST"
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	return string(buf[i:])
}

func present(tx *gorm.DB, rows []models.Process, withTree bool, depth int) ([]ProcessView, error) {
	if len(rows) == 0 {
		return []ProcessView{}, nil
	}
	labels, err := loadLabels(tx, idsOf(rows))
	if err != nil {
		return nil, err
	}
	views := make([]ProcessView, len(rows))
	for i, row := range rows {
		view, err := oneView(tx, row, labels[row.ID], withTree, depth)
		if err != nil {
			return nil, err
		}
		views[i] = view
	}
	return views, nil
}

func oneView(tx *gorm.DB, row models.Process, labels []Label, withTree bool, depth int) (ProcessView, error) {
	if labels == nil {
		labels = []Label{}
	}
	var parent *string
	if row.ParentID != nil {
		p, err := loadProcess(tx, *row.ParentID)
		if err != nil {
			return ProcessView{}, err
		}
		if p != nil {
			parent = &p.ProcessID
		}
	}
	var childrenCount int64
	if err := tx.Model(&models.Process{}).Where("parent_id = ?", row.ID).Count(&childrenCount).Error; err != nil {
		return ProcessView{}, err
	}
	view := ProcessView{
		ProcessID:       row.ProcessID,
		ParentProcessID: parent,
		Status:          row.Status,
		Title:           row.Title,
		ActionTitle:     row.ActionTitle,
		Progress:        row.Progress,
		StartTs:         row.StartTs,
		EndTs:           row.EndTs,
		ErrorMessage:    row.ErrorMessage,
		Labels:          labels,
		Counters:        row.Counters,
		TTL:             row.TTLSeconds,
		HasSubprocesses: childrenCount > 0,
	}
	if withTree && depth > 0 && childrenCount > 0 {
		var kids []models.Process
		if err := tx.Where("parent_id = ?", row.ID).Order("start_ts").Find(&kids).Error; err != nil {
			return ProcessView{}, err
		}
		nested, err := present(tx, kids, true, depth-1)
		if err != nil {
			return ProcessView{}, err
		}
		view.Children = nested
	}
	return view, nil
}

func like(value string) string {
	value = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`).Replace(value)
	return "%" + value + "%"
}
