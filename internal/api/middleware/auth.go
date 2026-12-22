package middleware

import (
	"context"
	"net/http"
	"strings"

	"progress_watcher/internal/engine"
	"progress_watcher/internal/secret"

	"github.com/labstack/echo/v4"
)

const principalKey = "principal"

func WriteError(c echo.Context, status int, code, message string) error {
	return c.JSON(status, map[string]any{
		"error": map[string]string{"code": code, "message": message},
	})
}

func Admin(mainKey string) echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			if !secret.Equal(c.Request().Header.Get("X-Main-Api-Key"), mainKey) {
				return WriteError(c, http.StatusUnauthorized, "unauthorized", "admin key is invalid")
			}
			return next(c)
		}
	}
}

// ReadAuthorizer checks a bearer token against the read token table.
type ReadAuthorizer interface {
	AuthorizeRead(ctx context.Context, plain string) (bool, error)
}

// Bearer authenticates the Authorization header. The master token has the
// "ingest" scope (which also allows reads); a stored read token has "read".
func Bearer(reads ReadAuthorizer, masterToken string, scopes ...string) echo.MiddlewareFunc {
	allowed := map[string]struct{}{}
	for _, scope := range scopes {
		allowed[scope] = struct{}{}
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			header := c.Request().Header.Get("Authorization")
			token, ok := strings.CutPrefix(header, "Bearer ")
			if !ok || token == "" {
				return WriteError(c, http.StatusUnauthorized, "unauthorized", "bearer token is required")
			}
			scope := ""
			if masterToken != "" && secret.Equal(token, masterToken) {
				scope = "ingest"
			} else {
				live, err := reads.AuthorizeRead(c.Request().Context(), token)
				if err != nil {
					return WriteError(c, http.StatusInternalServerError, "internal", "authentication failed")
				}
				if live {
					scope = "read"
				}
			}
			if scope == "" {
				return WriteError(c, http.StatusUnauthorized, "unauthorized", "token is invalid")
			}
			if _, ok := allowed[scope]; !ok {
				return WriteError(c, http.StatusForbidden, "forbidden", "token scope is not allowed")
			}
			c.Set(principalKey, engine.Principal{Scope: scope})
			return next(c)
		}
	}
}

func Principal(c echo.Context) engine.Principal {
	value, _ := c.Get(principalKey).(engine.Principal)
	return value
}
