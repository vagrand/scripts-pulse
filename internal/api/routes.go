package api

import (
	"net/http"
	"strings"
	"time"

	"progress_watcher/internal/api/handlers"
	"progress_watcher/internal/api/middleware"
	"progress_watcher/internal/engine"
	"progress_watcher/internal/hub"
	"progress_watcher/internal/ingest"

	"github.com/labstack/echo/v4"
	echoSwagger "github.com/swaggo/echo-swagger"
)

type Deps struct {
	Engine      *engine.Engine
	Hub         *hub.Hub
	Queue       *ingest.Queue
	MainKey     string
	MasterToken string
	TicketTTL   time.Duration
	CORSOrigin  string
}

func Register(e *echo.Echo, deps Deps) {
	h := &handlers.Handler{Engine: deps.Engine, Hub: deps.Hub, Queue: deps.Queue, TicketTTL: deps.TicketTTL}
	if deps.CORSOrigin != "" {
		e.Use(middlewareCORS(deps.CORSOrigin))
	}
	e.HideBanner = true
	e.HidePort = true
	e.HTTPErrorHandler = func(err error, c echo.Context) {
		if c.Response().Committed {
			return
		}
		code := http.StatusInternalServerError
		message := "request failed"
		if he, ok := err.(*echo.HTTPError); ok {
			code = he.Code
			if text, ok := he.Message.(string); ok && text != "" {
				message = text
			}
		}
		apiCode := "internal"
		if code == http.StatusNotFound {
			apiCode = "not_found"
			message = "resource was not found"
		}
		_ = middleware.WriteError(c, code, apiCode, message)
	}
	e.GET("/healthz", h.Health)
	e.GET("/readyz", h.Ready)
	e.GET("/swagger/*", echoSwagger.WrapHandler)
	e.GET("/ws", h.Socket)

	read := e.Group("/api/v1", middleware.Bearer(deps.Engine, deps.MasterToken, "read", "ingest"))
	read.GET("/processes", h.ListProcesses)
	read.GET("/processes/:processId", h.GetProcess)
	read.GET("/processes/:processId/events", h.ProcessEvents)
	read.GET("/labels", h.ListLabels)
	read.POST("/ws-tickets", h.IssueTicket)

	admin := e.Group("/api/v1/admin", middleware.Admin(deps.MainKey))
	admin.POST("/read-tokens", h.CreateReadToken)
	admin.GET("/read-tokens", h.ListReadTokens)
	admin.DELETE("/read-tokens/:id", h.RevokeReadToken)

	ingest := e.Group("/api/v1", middleware.Bearer(deps.Engine, deps.MasterToken, "ingest"))
	ingest.POST("/processes", h.Ingest)
	ingest.DELETE("/processes/:processId", h.DeleteProcess)
}

func middlewareCORS(origin string) echo.MiddlewareFunc {
	allowed := map[string]struct{}{}
	for _, item := range strings.Split(origin, ",") {
		item = strings.TrimSpace(item)
		if item != "" {
			allowed[item] = struct{}{}
		}
	}

	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			requestOrigin := c.Request().Header.Get("Origin")
			if _, ok := allowed[requestOrigin]; ok {
				c.Response().Header().Set("Access-Control-Allow-Origin", requestOrigin)
				c.Response().Header().Set("Vary", "Origin")
			} else if len(allowed) == 1 {
				for only := range allowed {
					c.Response().Header().Set("Access-Control-Allow-Origin", only)
				}
			}
			c.Response().Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
			c.Response().Header().Set("Access-Control-Allow-Methods", "GET, POST, DELETE, OPTIONS")
			if c.Request().Method == http.MethodOptions {
				return c.NoContent(http.StatusNoContent)
			}
			return next(c)
		}
	}
}
