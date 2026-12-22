package models

import (
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"time"
)

type WSTicket struct {
	ID        uint `gorm:"primaryKey"`
	TokenHash string
	ProcessID *string
	ExpiresAt time.Time
	UsedAt    *time.Time
}

func (WSTicket) TableName() string { return "ws_tickets" }

type ReadToken struct {
	ID        uint `gorm:"primaryKey"`
	Name      string
	TokenHash string
	CreatedAt time.Time
	RevokedAt *time.Time
}

func (ReadToken) TableName() string { return "read_tokens" }

type Counters struct {
	Total      int `json:"total"`
	Pending    int `json:"pending"`
	InProgress int `json:"in_progress"`
	Done       int `json:"done"`
	Error      int `json:"error"`
}

func (c Counters) Value() (driver.Value, error) {
	return json.Marshal(c)
}

func (c *Counters) Scan(src any) error {
	if src == nil {
		*c = Counters{}
		return nil
	}
	var raw []byte
	switch v := src.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return fmt.Errorf("counters: unsupported type %T", src)
	}
	if len(raw) == 0 {
		*c = Counters{}
		return nil
	}
	return json.Unmarshal(raw, c)
}

type Process struct {
	ID           uint `gorm:"primaryKey"`
	ParentID     *uint
	ProcessID    string
	Status       string
	Title        string
	ActionTitle  string
	ErrorMessage *string
	StartTs      int64
	EndTs        *int64
	Progress     float64
	Counters     Counters
	TTLSeconds   *int64
	UpdatedAt    time.Time
}

func (Process) TableName() string { return "processes" }

type Label struct {
	ID    uint `gorm:"primaryKey"`
	Name  string
	Value *string
}

func (Label) TableName() string { return "labels" }

type ProcessLabel struct {
	ProcessID uint `gorm:"primaryKey"`
	LabelID   uint `gorm:"primaryKey"`
}

func (ProcessLabel) TableName() string { return "process_labels" }

type JSONB map[string]any

func (j JSONB) Value() (driver.Value, error) {
	if j == nil {
		return []byte("{}"), nil
	}
	return json.Marshal(j)
}

func (j *JSONB) Scan(src any) error {
	if src == nil {
		*j = JSONB{}
		return nil
	}
	var raw []byte
	switch v := src.(type) {
	case []byte:
		raw = v
	case string:
		raw = []byte(v)
	default:
		return fmt.Errorf("jsonb: unsupported type %T", src)
	}
	if len(raw) == 0 {
		*j = JSONB{}
		return nil
	}
	return json.Unmarshal(raw, j)
}

type ProcessEvent struct {
	ID            uint `gorm:"primaryKey"`
	ProcessID     string
	EventID       *string
	SourceEventID *string
	ReceivedAt    time.Time
	Status        string
	Progress      float64
	ErrorMessage  *string
	Snapshot      JSONB
}

func (ProcessEvent) TableName() string { return "process_events" }
