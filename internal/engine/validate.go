package engine

import "strings"

const (
	maxDepth = 8
	// MinTTL and MaxTTL bound the per-process history TTL, in seconds.
	MinTTL int64 = 60
	MaxTTL int64 = 10 * 365 * 24 * 3600
)

type Upsert struct {
	EventID         *string  `json:"eventId"`
	ProcessID       string   `json:"processId"`
	ParentProcessID *string  `json:"parentProcessId"`
	Status          string   `json:"status"`
	Title           string   `json:"title"`
	ActionTitle     string   `json:"actionTitle"`
	Progress        float64  `json:"progress"`
	ErrorMessage    *string  `json:"errorMessage"`
	StartTs         *int64   `json:"startTs"`
	EndTs           *int64   `json:"endTs"`
	Labels          *[]Label `json:"labels"`
	// TTL is how many seconds a finished process stays in the history (at least 60).
	// Omitted or null keeps the process forever; on an update it leaves the stored value unchanged. A tree has one ttl: the largest value
	// sent for any of its nodes applies to the whole tree.
	TTL          *int64   `json:"ttl"`
	Subprocesses []Upsert `json:"subprocesses"`
}

type item struct {
	Upsert
	SetParent bool
	ParentExt *string
}

func validateUpsert(in *Upsert) error {
	if in.EventID != nil && len(*in.EventID) != 36 {
		return invalid("eventId must be 36 characters")
	}
	seen := map[string]struct{}{}
	return validateNode(in, 1, seen)
}

func validateNode(in *Upsert, depth int, seen map[string]struct{}) error {
	if depth > maxDepth {
		return invalid("process tree is deeper than 8 levels")
	}
	if len(in.ProcessID) != 36 {
		return invalid("processId must be 36 characters")
	}
	if _, ok := seen[in.ProcessID]; ok {
		return invalid("processId is repeated in the request")
	}
	seen[in.ProcessID] = struct{}{}
	switch in.Status {
	case "pending", "in_progress", "done", "error":
	default:
		return invalid("status is invalid")
	}
	if strings.TrimSpace(in.Title) == "" || len(in.Title) > 1024 {
		return invalid("title must be 1 to 1024 characters")
	}
	if len(in.ActionTitle) > 1024 {
		return invalid("actionTitle is too long")
	}
	if in.ErrorMessage != nil && len(*in.ErrorMessage) > 1024 {
		return invalid("errorMessage is too long")
	}
	if in.TTL != nil && (*in.TTL < MinTTL || *in.TTL > MaxTTL) {
		return invalid("ttl must be between 60 seconds and 10 years, or null")
	}
	if in.Progress < 0 {
		return invalid("progress must be zero or positive")
	}
	if in.ParentProcessID != nil && len(*in.ParentProcessID) != 36 {
		return invalid("parentProcessId must be 36 characters")
	}
	if in.ParentProcessID != nil && *in.ParentProcessID == in.ProcessID {
		return invalid("process cannot be its own parent")
	}
	if in.Labels != nil {
		for _, label := range *in.Labels {
			if strings.TrimSpace(label.Name) == "" || len(strings.TrimSpace(label.Name)) > 255 {
				return invalid("label name is invalid")
			}
			if label.Value != nil && len(strings.TrimSpace(*label.Value)) > 255 {
				return invalid("label value is too long")
			}
		}
	}
	for i := range in.Subprocesses {
		if err := validateNode(&in.Subprocesses[i], depth+1, seen); err != nil {
			return err
		}
	}
	return nil
}

func flatten(in *Upsert) []item {
	var out []item
	var walk func(n *Upsert, setParent bool, parent *string)
	walk = func(n *Upsert, setParent bool, parent *string) {
		out = append(out, item{Upsert: *n, SetParent: setParent, ParentExt: parent})
		for i := range n.Subprocesses {
			id := n.ProcessID
			walk(&n.Subprocesses[i], true, &id)
		}
	}
	walk(in, in.ParentProcessID != nil, in.ParentProcessID)
	return out
}

func labelInputs(items []item) []Label {
	seen := map[string]struct{}{}
	var labels []Label
	for _, it := range items {
		if it.Labels == nil {
			continue
		}
		for _, label := range *it.Labels {
			name := strings.TrimSpace(label.Name)
			if name == "" {
				continue
			}
			var value *string
			if label.Value != nil {
				trimmed := strings.TrimSpace(*label.Value)
				if trimmed != "" {
					value = &trimmed
				}
			}
			next := Label{Name: name, Value: value}
			key := labelKey(next)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			labels = append(labels, next)
		}
	}
	return labels
}

func Validate(in *Upsert) error {
	return validateUpsert(in)
}
