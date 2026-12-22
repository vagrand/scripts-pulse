package engine

import (
	"context"
	"strings"
	"time"

	"progress_watcher/internal/db/models"
	"progress_watcher/internal/secret"
)

// ReadTokenInfo describes a stored read token. The plaintext is never stored.
type ReadTokenInfo struct {
	ID        uint       `json:"id"`
	Name      string     `json:"name"`
	CreatedAt time.Time  `json:"createdAt"`
	RevokedAt *time.Time `json:"revokedAt"`
}

func readTokenInfo(row models.ReadToken) ReadTokenInfo {
	return ReadTokenInfo{ID: row.ID, Name: row.Name, CreatedAt: row.CreatedAt, RevokedAt: row.RevokedAt}
}

// CreateReadToken generates a new read token and stores its hash.
// The plaintext is returned once and cannot be recovered later.
func (e *Engine) CreateReadToken(ctx context.Context, name string) (string, ReadTokenInfo, error) {
	name = strings.TrimSpace(name)
	if name == "" || len(name) > 255 {
		return "", ReadTokenInfo{}, invalid("name is required and must be at most 255 characters")
	}
	plain, err := secret.NewToken()
	if err != nil {
		return "", ReadTokenInfo{}, err
	}
	row := models.ReadToken{Name: name, TokenHash: secret.Hash(plain), CreatedAt: e.now()}
	if err := e.DB.WithContext(ctx).Create(&row).Error; err != nil {
		return "", ReadTokenInfo{}, err
	}
	return plain, readTokenInfo(row), nil
}

// ListReadTokens returns all read tokens, newest first.
func (e *Engine) ListReadTokens(ctx context.Context) ([]ReadTokenInfo, error) {
	var rows []models.ReadToken
	if err := e.DB.WithContext(ctx).Order("id DESC").Find(&rows).Error; err != nil {
		return nil, err
	}
	out := make([]ReadTokenInfo, len(rows))
	for i, row := range rows {
		out[i] = readTokenInfo(row)
	}
	return out, nil
}

// RevokeReadToken marks a token as revoked. Revoking twice is not an error.
func (e *Engine) RevokeReadToken(ctx context.Context, id uint) error {
	var row models.ReadToken
	db := e.DB.WithContext(ctx)
	if err := db.First(&row, id).Error; err != nil {
		return missing("read token was not found")
	}
	if row.RevokedAt != nil {
		return nil
	}
	return db.Model(&models.ReadToken{}).Where("id = ?", id).Update("revoked_at", e.now()).Error
}

// AuthorizeRead reports whether the plaintext is a live (not revoked) read token.
func (e *Engine) AuthorizeRead(ctx context.Context, plain string) (bool, error) {
	if plain == "" {
		return false, nil
	}
	var count int64
	err := e.DB.WithContext(ctx).Model(&models.ReadToken{}).
		Where("token_hash = ? AND revoked_at IS NULL", secret.Hash(plain)).
		Count(&count).Error
	return count > 0, err
}
