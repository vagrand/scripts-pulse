package engine

import (
	"context"
	"errors"
	"sort"
	"time"

	"progress_watcher/internal/db/models"
	"progress_watcher/internal/tree"

	"gorm.io/gorm"
)

type NodeChange struct {
	ProcessID       string          `json:"processId"`
	ParentProcessID *string         `json:"parentProcessId"`
	AncestorIDs     []string        `json:"-"`
	Status          string          `json:"status"`
	Progress        float64         `json:"progress"`
	EndTs           *int64          `json:"endTs"`
	Counters        models.Counters `json:"counters"`
}

type IngestResult struct {
	Duplicate     bool         `json:"duplicate"`
	RootProcessID string       `json:"rootProcessId"`
	Updated       []NodeChange `json:"updated"`
}

type view struct {
	Process models.Process
	Labels  []Label
	Parent  string
}

func (e *Engine) Ingest(ctx context.Context, in Upsert) (IngestResult, error) {
	if err := validateUpsert(&in); err != nil {
		return IngestResult{}, err
	}
	result := IngestResult{Updated: []NodeChange{}}
	err := e.tx(ctx, func(tx *gorm.DB) error {
		if in.EventID != nil {
			var count int64
			if err := tx.Model(&models.ProcessEvent{}).
				Where("event_id = ?", *in.EventID).
				Count(&count).Error; err != nil {
				return err
			}
			if count > 0 {
				result.Duplicate = true
				result.RootProcessID = in.ProcessID
				if row, err := findProcess(tx, in.ProcessID); err != nil {
					return err
				} else if row != nil {
					root, err := rootID(tx, row.ID)
					if err != nil {
						return err
					}
					loaded, err := loadProcess(tx, root)
					if err != nil || loaded == nil {
						return err
					}
					result.RootProcessID = loaded.ProcessID
				}
				return nil
			}
		}

		items := flatten(&in)
		if items[0].SetParent {
			parent, err := findProcess(tx, *items[0].ParentExt)
			if err != nil {
				return err
			}
			if parent == nil {
				return invalid("parent process was not found")
			}
		}

		before, err := snapshotTrees(tx, items)
		if err != nil {
			return err
		}
		oldRoots := map[uint]struct{}{}
		for _, it := range items {
			if row, err := findProcess(tx, it.ProcessID); err != nil {
				return err
			} else if row != nil {
				root, err := rootID(tx, row.ID)
				if err != nil {
					return err
				}
				oldRoots[root] = struct{}{}
			}
		}

		now := e.now().Unix()
		for _, it := range items {
			if err := upsertItem(tx, it, now); err != nil {
				return err
			}
		}
		if err := touchMessage(tx, items, time.Unix(now, 0)); err != nil {
			return err
		}

		top, err := findProcess(tx, in.ProcessID)
		if err != nil || top == nil {
			return err
		}
		destRoot, err := rootID(tx, top.ID)
		if err != nil {
			return err
		}

		if err := applyLabels(tx, destRoot, labelInputs(items)); err != nil {
			return err
		}
		if err := applyTTL(tx, destRoot); err != nil {
			return err
		}
		if err := rollupTree(tx, destRoot, now); err != nil {
			return err
		}
		for root := range oldRoots {
			if root == destRoot {
				continue
			}
			if err := rollupTree(tx, root, now); err != nil {
				return err
			}
		}
		if err := reopenAutoDone(tx, items); err != nil {
			return err
		}

		roots := map[uint]struct{}{destRoot: {}}
		for root := range oldRoots {
			roots[root] = struct{}{}
		}
		after := map[uint]view{}
		for root := range roots {
			part, err := snapshotTree(tx, root)
			if err != nil {
				return err
			}
			for id, v := range part {
				after[id] = v
			}
		}

		changes := diffViews(before, after)
		result.Updated = changes
		dest, err := loadProcess(tx, destRoot)
		if err != nil || dest == nil {
			return err
		}
		result.RootProcessID = dest.ProcessID
		if result.Updated == nil {
			result.Updated = []NodeChange{}
		}

		received := e.now()
		for _, change := range changes {
			ev := eventFromChange(change, received)
			if in.EventID != nil && change.ProcessID == in.ProcessID {
				ev.EventID = in.EventID
			} else if in.EventID != nil {
				ev.SourceEventID = in.EventID
			}
			if err := tx.Create(&ev).Error; err != nil {
				return err
			}
		}
		if in.EventID != nil && !containsProcess(changes, in.ProcessID) {
			row, err := findProcess(tx, in.ProcessID)
			if err != nil || row == nil {
				return err
			}
			labels, err := loadLabels(tx, []uint{row.ID})
			if err != nil {
				return err
			}
			ev := eventFromProcess(*row, labels[row.ID], received)
			ev.EventID = in.EventID
			if err := tx.Create(&ev).Error; err != nil {
				return err
			}
		}
		return nil
	})
	return result, err
}

func snapshotTrees(tx *gorm.DB, items []item) (map[uint]view, error) {
	roots := map[uint]struct{}{}
	for _, it := range items {
		row, err := findProcess(tx, it.ProcessID)
		if err != nil || row == nil {
			continue
		}
		root, err := rootID(tx, row.ID)
		if err != nil {
			return nil, err
		}
		roots[root] = struct{}{}
	}
	if items[0].SetParent {
		parent, err := findProcess(tx, *items[0].ParentExt)
		if err != nil {
			return nil, err
		}
		if parent != nil {
			root, err := rootID(tx, parent.ID)
			if err != nil {
				return nil, err
			}
			roots[root] = struct{}{}
		}
	}
	out := map[uint]view{}
	for root := range roots {
		part, err := snapshotTree(tx, root)
		if err != nil {
			return nil, err
		}
		for id, v := range part {
			out[id] = v
		}
	}
	return out, nil
}

func snapshotTree(tx *gorm.DB, root uint) (map[uint]view, error) {
	rows, err := loadTree(tx, root)
	if err != nil {
		return nil, err
	}
	labels, err := loadLabels(tx, idsOf(rows))
	if err != nil {
		return nil, err
	}
	byID := map[uint]models.Process{}
	for _, row := range rows {
		byID[row.ID] = row
	}
	out := map[uint]view{}
	for _, row := range rows {
		parent := ""
		if row.ParentID != nil {
			parent = byID[*row.ParentID].ProcessID
		}
		out[row.ID] = view{Process: row, Labels: append([]Label(nil), labels[row.ID]...), Parent: parent}
	}
	return out, nil
}

func reopenAutoDone(tx *gorm.DB, items []item) error {
	for _, it := range items {
		if it.Status != tree.StatusPending && it.Status != tree.StatusInProgress {
			continue
		}
		row, err := findProcess(tx, it.ProcessID)
		if err != nil || row == nil {
			return err
		}
		if row.Status == tree.StatusAutoDone {
			row.Status = it.Status
			row.EndTs = nil
			if err := tx.Save(row).Error; err != nil {
				return err
			}
		}
		for i := 0; i < 64 && row.ParentID != nil; i++ {
			row, err = loadProcess(tx, *row.ParentID)
			if err != nil || row == nil {
				return err
			}
			if row.Status != tree.StatusAutoDone {
				continue
			}
			row.Status = tree.StatusInProgress
			row.EndTs = nil
			if err := tx.Save(row).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func upsertItem(tx *gorm.DB, it item, now int64) error {
	var parentID *uint
	if it.SetParent {
		parent, err := findProcess(tx, *it.ParentExt)
		if err != nil {
			return err
		}
		if parent == nil {
			return invalid("parent process was not found")
		}
		parentID = &parent.ID
	}
	existing, err := findProcess(tx, it.ProcessID)
	if err != nil {
		return err
	}
	start := now
	if it.StartTs != nil && *it.StartTs > 0 {
		start = *it.StartTs
	}
	progress := tree.LeafProgress(it.Status, it.Progress)
	if existing == nil {
		row := models.Process{
			ParentID:     parentID,
			ProcessID:    it.ProcessID,
			Status:       it.Status,
			Title:        it.Title,
			ActionTitle:  it.ActionTitle,
			ErrorMessage: it.ErrorMessage,
			StartTs:      start,
			EndTs:        it.EndTs,
			Progress:     progress,
			TTLSeconds:   it.TTL,
			UpdatedAt:    time.Unix(now, 0),
		}
		return tx.Create(&row).Error
	}
	if parentID != nil {
		cycle, err := createsCycle(tx, existing.ID, *parentID)
		if err != nil {
			return err
		}
		if cycle {
			return invalid("process parent would create a cycle")
		}
		existing.ParentID = parentID
	}
	if it.StartTs != nil && *it.StartTs > 0 {
		existing.StartTs = *it.StartTs
	} else if existing.StartTs == 0 {
		existing.StartTs = now
	}
	existing.Status = it.Status
	existing.Title = it.Title
	existing.ActionTitle = it.ActionTitle
	existing.ErrorMessage = it.ErrorMessage
	existing.EndTs = it.EndTs
	existing.Progress = progress
	if it.TTL != nil {
		existing.TTLSeconds = it.TTL
	}
	existing.UpdatedAt = time.Unix(now, 0)
	return tx.Save(existing).Error
}

// applyTTL gives the whole tree one ttl: the largest one any of its nodes carries.
// A larger ttl that arrives on a subprocess therefore spreads to the root and to
// every other node; a smaller one never shortens what the tree already has.
func applyTTL(tx *gorm.DB, root uint) error {
	nodes, err := loadTree(tx, root)
	if err != nil {
		return err
	}
	var longest *int64
	for _, node := range nodes {
		if node.TTLSeconds != nil && (longest == nil || *node.TTLSeconds > *longest) {
			longest = node.TTLSeconds
		}
	}
	if longest == nil {
		return nil
	}
	return tx.Model(&models.Process{}).
		Where("id IN ? AND (ttl_seconds IS NULL OR ttl_seconds <> ?)", idsOf(nodes), *longest).
		Update("ttl_seconds", *longest).Error
}

func applyLabels(tx *gorm.DB, root uint, extra []Label) error {
	rows, err := loadTree(tx, root)
	if err != nil {
		return err
	}
	current, err := loadLabels(tx, idsOf(rows))
	if err != nil {
		return err
	}
	set := map[string]Label{}
	for _, labels := range current {
		for _, label := range labels {
			set[labelKey(label)] = label
		}
	}
	for _, label := range extra {
		set[labelKey(label)] = label
	}
	labels := make([]Label, 0, len(set))
	for _, label := range set {
		labels = append(labels, label)
	}
	sort.Slice(labels, func(i, j int) bool { return labelKey(labels[i]) < labelKey(labels[j]) })

	ids := idsOf(rows)
	if err := tx.Where("process_id IN ?", ids).Delete(&models.ProcessLabel{}).Error; err != nil {
		return err
	}
	if len(labels) == 0 {
		return nil
	}
	labelIDs := make([]uint, 0, len(labels))
	for _, label := range labels {
		var row models.Label
		query := tx.Where("name = ?", label.Name)
		if label.Value == nil {
			query = query.Where("value IS NULL")
		} else {
			query = query.Where("value = ?", *label.Value)
		}
		err := query.First(&row).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			row = models.Label{Name: label.Name, Value: label.Value}
			if err := tx.Create(&row).Error; err != nil {
				return err
			}
		} else if err != nil {
			return err
		}
		labelIDs = append(labelIDs, row.ID)
	}
	links := make([]models.ProcessLabel, 0, len(ids)*len(labelIDs))
	for _, pid := range ids {
		for _, lid := range labelIDs {
			links = append(links, models.ProcessLabel{ProcessID: pid, LabelID: lid})
		}
	}
	return tx.Create(&links).Error
}

func rollupTree(tx *gorm.DB, root uint, now int64) error {
	rows, err := loadTree(tx, root)
	if err != nil {
		return err
	}
	byID := map[uint]*models.Process{}
	for i := range rows {
		byID[rows[i].ID] = &rows[i]
	}
	children := map[uint][]*models.Process{}
	var top *models.Process
	for _, row := range byID {
		if row.ParentID == nil || byID[*row.ParentID] == nil {
			top = row
			continue
		}
		children[*row.ParentID] = append(children[*row.ParentID], row)
	}
	var walk func(*models.Process)
	walk = func(n *models.Process) {
		kids := children[n.ID]
		for _, kid := range kids {
			walk(kid)
		}
		if len(kids) == 0 {
			n.Counters = models.Counters{}
			return
		}
		folded := make([]tree.Child, len(kids))
		for i, kid := range kids {
			folded[i] = tree.Child{Status: kid.Status, Progress: kid.Progress}
		}
		got := tree.Rollup(folded, n.EndTs, now)
		n.Status = got.Status
		n.Progress = got.Progress
		n.EndTs = got.EndTs
		n.Counters = models.Counters{
			Total: got.Counters.Total, Pending: got.Counters.Pending,
			InProgress: got.Counters.InProgress, Done: got.Counters.Done, Error: got.Counters.Error,
		}
	}
	if top == nil {
		return nil
	}
	walk(top)
	for _, row := range byID {
		if err := tx.Save(row).Error; err != nil {
			return err
		}
	}
	return nil
}

func diffViews(before, after map[uint]view) []NodeChange {
	var out []NodeChange
	for id, next := range after {
		prev, ok := before[id]
		if ok && sameView(prev, next) {
			continue
		}
		out = append(out, changeOf(next, after))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ProcessID < out[j].ProcessID })
	return out
}

func sameView(a, b view) bool {
	if a.Process.Status != b.Process.Status || a.Process.Title != b.Process.Title || a.Process.ActionTitle != b.Process.ActionTitle {
		return false
	}
	if a.Process.Progress != b.Process.Progress || a.Process.StartTs != b.Process.StartTs || a.Parent != b.Parent {
		return false
	}
	if !sameInt64(a.Process.EndTs, b.Process.EndTs) || !sameString(a.Process.ErrorMessage, b.Process.ErrorMessage) {
		return false
	}
	if a.Process.Counters != b.Process.Counters {
		return false
	}
	if len(a.Labels) != len(b.Labels) {
		return false
	}
	for i := range a.Labels {
		if labelKey(a.Labels[i]) != labelKey(b.Labels[i]) {
			return false
		}
	}
	return true
}

func sameInt64(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func sameString(a, b *string) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func changeOf(v view, all map[uint]view) NodeChange {
	var parent *string
	if v.Parent != "" {
		parent = &v.Parent
	}
	return NodeChange{
		ProcessID:       v.Process.ProcessID,
		ParentProcessID: parent,
		AncestorIDs:     ancestors(v.Process.ID, all),
		Status:          v.Process.Status,
		Progress:        v.Process.Progress,
		EndTs:           v.Process.EndTs,
		Counters:        v.Process.Counters,
	}
}

func ancestors(id uint, all map[uint]view) []string {
	var out []string
	current := all[id]
	for i := 0; i < 64 && current.Process.ParentID != nil; i++ {
		parent, ok := all[*current.Process.ParentID]
		if !ok {
			break
		}
		out = append(out, parent.Process.ProcessID)
		current = parent
	}
	return out
}

func containsProcess(changes []NodeChange, processID string) bool {
	for _, change := range changes {
		if change.ProcessID == processID {
			return true
		}
	}
	return false
}

func eventFromChange(change NodeChange, received time.Time) models.ProcessEvent {
	return models.ProcessEvent{
		ProcessID:  change.ProcessID,
		ReceivedAt: received,
		Status:     change.Status,
		Progress:   change.Progress,
		Snapshot:   models.JSONB{"processId": change.ProcessID, "status": change.Status, "progress": change.Progress},
	}
}

func eventFromProcess(row models.Process, labels []Label, received time.Time) models.ProcessEvent {
	return models.ProcessEvent{
		ProcessID:    row.ProcessID,
		ReceivedAt:   received,
		Status:       row.Status,
		Progress:     row.Progress,
		ErrorMessage: row.ErrorMessage,
		Snapshot:     models.JSONB{"processId": row.ProcessID, "status": row.Status, "progress": row.Progress, "labels": labels},
	}
}
