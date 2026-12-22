package handlers

import (
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"progress_watcher/internal/api/handlers/dto"
	"progress_watcher/internal/api/middleware"
	"progress_watcher/internal/db/repository"
	"progress_watcher/internal/engine"
	"progress_watcher/internal/hub"
	"progress_watcher/internal/ingest"

	"github.com/coder/websocket"
	"github.com/labstack/echo/v4"
)

type Handler struct {
	Engine    *engine.Engine
	Hub       *hub.Hub
	Queue     *ingest.Queue
	TicketTTL time.Duration
}

func (h *Handler) fail(c echo.Context, err error) error {
	var apiErr *engine.Error
	if errors.As(err, &apiErr) {
		return middleware.WriteError(c, apiErr.Status, apiErr.Code, apiErr.Message)
	}
	return middleware.WriteError(c, http.StatusInternalServerError, "internal", "request failed")
}

// Health godoc
// @Summary Service is running
// @Tags health
// @Success 200 {object} map[string]string
// @Router /healthz [get]
func (h *Handler) Health(c echo.Context) error {
	return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
}

// Ready godoc
// @Summary Database is reachable
// @Tags health
// @Success 200 {object} map[string]string
// @Failure 503 {object} map[string]any
// @Router /readyz [get]
func (h *Handler) Ready(c echo.Context) error {
	if err := repository.Ping(c.Request().Context(), h.Engine.DB); err != nil {
		return c.JSON(http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
	}
	return c.JSON(http.StatusOK, map[string]string{"status": "ok"})
}

// Ingest godoc
// @Summary Upsert a process tree
// @Tags processes
// @Accept json
// @Produce json
// @Param Authorization header string true "Bearer ingest token"
// @Param body body engine.Upsert true "Process"
// @Success 202 {object} map[string]any
// @Failure 403 {object} map[string]any
// @Failure 422 {object} map[string]any
// @Security BearerAuth
// @Router /api/v1/processes [post]
func (h *Handler) Ingest(c echo.Context) error {
	started := time.Now()
	var body engine.Upsert
	if err := c.Bind(&body); err != nil {
		return middleware.WriteError(c, http.StatusUnprocessableEntity, "validation", "request body is invalid")
	}
	eventID := ""
	if body.EventID != nil {
		eventID = *body.EventID
	}
	if err := engine.Validate(&body); err != nil {
		slog.Info("process ingest", "result", "error", "processId", body.ProcessID, "eventId", eventID, "duration", time.Since(started).String())
		return h.fail(c, err)
	}
	if body.ParentProcessID != nil {
		if _, err := h.Engine.Get(c.Request().Context(), *body.ParentProcessID, false); err != nil {
			slog.Info("process ingest", "result", "error", "processId", body.ProcessID, "eventId", eventID, "duration", time.Since(started).String())
			return middleware.WriteError(c, http.StatusUnprocessableEntity, "validation", "parent process was not found")
		}
	}
	if !h.Queue.Submit(body) {
		return middleware.WriteError(c, http.StatusServiceUnavailable, "busy", "ingest queue is full")
	}
	slog.Info("process ingest", "result", "accepted", "processId", body.ProcessID, "eventId", eventID, "duration", time.Since(started).String())
	return c.JSON(http.StatusAccepted, map[string]any{"accepted": true, "processId": body.ProcessID})
}

// ListProcesses godoc
// @Summary List processes
// @Tags processes
// @Produce json
// @Param Authorization header string true "Bearer token"
// @Param status query string false "Status"
// @Param labelName query []string false "Label name, repeated and combined with AND"
// @Param labelValue query []string false "Label value paired with labelName"
// @Param sort query string false "startTs or endTs"
// @Param order query string false "asc or desc"
// @Param title query string false "Title substring"
// @Param processId query string false "External id"
// @Param parentProcessId query string false "Parent external id"
// @Param error query string false "Error substring"
// @Param from query int false "startTs from"
// @Param to query int false "startTs to"
// @Param page query int false "Page"
// @Param limit query int false "Page size"
// @Success 200 {object} engine.ListResult
// @Security BearerAuth
// @Router /api/v1/processes [get]
func (h *Handler) ListProcesses(c echo.Context) error {
	query, err := listQuery(c)
	if err != nil {
		return h.fail(c, err)
	}
	result, err := h.Engine.List(c.Request().Context(), query)
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

// GetProcess godoc
// @Summary Read a process
// @Tags processes
// @Produce json
// @Param Authorization header string true "Bearer token"
// @Param processId path string true "External id"
// @Param tree query bool false "Include descendants"
// @Success 200 {object} engine.ProcessView
// @Security BearerAuth
// @Router /api/v1/processes/{processId} [get]
func (h *Handler) GetProcess(c echo.Context) error {
	view, err := h.Engine.Get(c.Request().Context(), c.Param("processId"), c.QueryParam("tree") == "1")
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusOK, view)
}

// ProcessEvents godoc
// @Summary Process history
// @Tags processes
// @Produce json
// @Param Authorization header string true "Bearer token"
// @Param processId path string true "External id"
// @Param page query int false "Page"
// @Param limit query int false "Page size"
// @Success 200 {object} engine.EventPage
// @Security BearerAuth
// @Router /api/v1/processes/{processId}/events [get]
func (h *Handler) ProcessEvents(c echo.Context) error {
	page, _ := strconv.Atoi(c.QueryParam("page"))
	limit, _ := strconv.Atoi(c.QueryParam("limit"))
	result, err := h.Engine.Events(c.Request().Context(), c.Param("processId"), page, limit)
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusOK, result)
}

// DeleteProcess godoc
// @Summary Delete a process and its descendants
// @Tags processes
// @Param Authorization header string true "Bearer token"
// @Param processId path string true "External id"
// @Success 200 {object} map[string]bool
// @Security BearerAuth
// @Router /api/v1/processes/{processId} [delete]
func (h *Handler) DeleteProcess(c echo.Context) error {
	updated, err := h.Engine.Delete(c.Request().Context(), c.Param("processId"))
	if err != nil {
		return h.fail(c, err)
	}
	if len(updated) > 0 {
		root := updated[0].ProcessID
		if len(updated[0].AncestorIDs) > 0 {
			root = updated[0].AncestorIDs[len(updated[0].AncestorIDs)-1]
		}
		if tree, treeErr := h.Engine.Get(c.Request().Context(), root, true); treeErr == nil {
			h.Hub.PublishTree(tree, updated, h.Engine.NowUnix())
		}
	}
	return c.JSON(http.StatusOK, map[string]bool{"deleted": true})
}

// ListLabels godoc
// @Summary Search labels by name or value
// @Tags labels
// @Produce json
// @Param Authorization header string true "Bearer token"
// @Param q query string false "Name or value substring"
// @Success 200 {object} map[string]any
// @Security BearerAuth
// @Router /api/v1/labels [get]
func (h *Handler) ListLabels(c echo.Context) error {
	labels, err := h.Engine.Labels(c.Request().Context(), c.QueryParam("q"))
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusOK, map[string]any{"labels": labels})
}

// IssueTicket godoc
// @Summary Issue a one-time websocket ticket
// @Tags websocket
// @Accept json
// @Produce json
// @Param Authorization header string true "Bearer token"
// @Param body body dto.Ticket false "Optional process"
// @Success 200 {object} map[string]any
// @Security BearerAuth
// @Router /api/v1/ws-tickets [post]
func (h *Handler) IssueTicket(c echo.Context) error {
	var body dto.Ticket
	if c.Request().ContentLength > 0 {
		if err := c.Bind(&body); err != nil {
			return middleware.WriteError(c, http.StatusUnprocessableEntity, "validation", "request body is invalid")
		}
	}
	ticket, expires, err := h.Engine.IssueTicket(c.Request().Context(), body.ProcessID, h.TicketTTL)
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusOK, map[string]any{"ticket": ticket, "expiresAt": expires.UTC().Format(time.RFC3339)})
}

func (h *Handler) Socket(c echo.Context) error {
	processID := ""
	ancestors := []string{}
	if raw := readToken(c); raw != "" {
		live, err := h.Engine.AuthorizeRead(c.Request().Context(), raw)
		if err != nil {
			return h.fail(c, err)
		}
		if !live {
			return middleware.WriteError(c, http.StatusUnauthorized, "unauthorized", "token is invalid")
		}
	} else {
		ticket, err := h.Engine.ConsumeTicket(c.Request().Context(), c.QueryParam("ticket"))
		if err != nil {
			return h.fail(c, err)
		}
		if ticket.ProcessID != nil {
			processID = *ticket.ProcessID
			ancestors, err = h.Engine.AncestorIDs(c.Request().Context(), processID)
			if err != nil {
				return h.fail(c, err)
			}
		}
	}
	conn, err := websocket.Accept(c.Response(), c.Request(), &websocket.AcceptOptions{InsecureSkipVerify: true})
	if err != nil {
		return nil
	}
	var processes any
	readCtx := c.Request().Context()
	if processID == "" {
		list, err := h.Engine.List(readCtx, engine.ListQuery{Limit: 100})
		if err == nil {
			trees := make([]engine.ProcessView, 0, len(list.Processes))
			for _, row := range list.Processes {
				tree, treeErr := h.Engine.Get(readCtx, row.ProcessID, true)
				if treeErr != nil {
					trees = append(trees, row)
					continue
				}
				trees = append(trees, tree)
			}
			processes = trees
		}
	} else {
		view, err := h.Engine.Get(readCtx, processID, true)
		if err == nil {
			processes = []engine.ProcessView{view}
		}
	}
	if err := hub.WriteJSON(conn, map[string]string{"type": "ready"}); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "write")
		return nil
	}
	if err := hub.WriteJSON(conn, map[string]any{"type": "snapshot", "processes": processes}); err != nil {
		_ = conn.Close(websocket.StatusInternalError, "write")
		return nil
	}
	client := h.Hub.Add(conn, processID, ancestors)
	ctx := c.Request().Context()
	for {
		_, _, err := conn.Read(ctx)
		if err != nil {
			h.Hub.Remove(client)
			return nil
		}
	}
}

// readToken returns a read token passed as a Bearer header or a "token" query parameter.
func readToken(c echo.Context) string {
	if token, ok := strings.CutPrefix(c.Request().Header.Get("Authorization"), "Bearer "); ok && token != "" {
		return token
	}
	return c.QueryParam("token")
}

// CreateReadToken godoc
// @Summary Create a read token
// @Description Returns the plaintext token once. Only its hash is stored.
// @Tags admin
// @Accept json
// @Produce json
// @Param X-Main-Api-Key header string true "Admin key"
// @Param body body dto.CreateReadToken true "Token name"
// @Success 201 {object} map[string]any
// @Failure 401 {object} map[string]any
// @Failure 422 {object} map[string]any
// @Router /api/v1/admin/read-tokens [post]
func (h *Handler) CreateReadToken(c echo.Context) error {
	var body dto.CreateReadToken
	if err := c.Bind(&body); err != nil {
		return middleware.WriteError(c, http.StatusUnprocessableEntity, "validation", "request body is invalid")
	}
	plain, info, err := h.Engine.CreateReadToken(c.Request().Context(), body.Name)
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusCreated, map[string]any{"token": plain, "readToken": info})
}

// ListReadTokens godoc
// @Summary List read tokens
// @Description Token values are never returned.
// @Tags admin
// @Produce json
// @Param X-Main-Api-Key header string true "Admin key"
// @Success 200 {object} map[string]any
// @Failure 401 {object} map[string]any
// @Router /api/v1/admin/read-tokens [get]
func (h *Handler) ListReadTokens(c echo.Context) error {
	items, err := h.Engine.ListReadTokens(c.Request().Context())
	if err != nil {
		return h.fail(c, err)
	}
	return c.JSON(http.StatusOK, map[string]any{"readTokens": items})
}

// RevokeReadToken godoc
// @Summary Revoke a read token
// @Tags admin
// @Param X-Main-Api-Key header string true "Admin key"
// @Param id path int true "Read token id"
// @Success 204
// @Failure 401 {object} map[string]any
// @Failure 404 {object} map[string]any
// @Router /api/v1/admin/read-tokens/{id} [delete]
func (h *Handler) RevokeReadToken(c echo.Context) error {
	id, err := strconv.ParseUint(c.Param("id"), 10, 32)
	if err != nil {
		return middleware.WriteError(c, http.StatusUnprocessableEntity, "validation", "id is invalid")
	}
	if err := h.Engine.RevokeReadToken(c.Request().Context(), uint(id)); err != nil {
		return h.fail(c, err)
	}
	return c.NoContent(http.StatusNoContent)
}

func listQuery(c echo.Context) (engine.ListQuery, error) {
	q := engine.ListQuery{
		Status:          c.QueryParam("status"),
		Title:           c.QueryParam("title"),
		Sort:            c.QueryParam("sort"),
		Order:           c.QueryParam("order"),
		ProcessID:       c.QueryParam("processId"),
		ParentProcessID: c.QueryParam("parentProcessId"),
		Error:           c.QueryParam("error"),
	}
	names := c.QueryParams()["labelName"]
	values := c.QueryParams()["labelValue"]
	for i, name := range names {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		label := engine.Label{Name: name}
		if i < len(values) && strings.TrimSpace(values[i]) != "" {
			value := strings.TrimSpace(values[i])
			label.Value = &value
		}
		q.Labels = append(q.Labels, label)
	}
	if raw := c.QueryParam("page"); raw != "" {
		page, err := strconv.Atoi(raw)
		if err != nil {
			return q, invalidQuery("page is invalid")
		}
		q.Page = page
	}
	if raw := c.QueryParam("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil {
			return q, invalidQuery("limit is invalid")
		}
		q.Limit = limit
	}
	if raw := c.QueryParam("from"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return q, invalidQuery("from is invalid")
		}
		q.From = &value
	}
	if raw := c.QueryParam("to"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			return q, invalidQuery("to is invalid")
		}
		q.To = &value
	}
	return q, nil
}

func invalidQuery(message string) error {
	return &engine.Error{Status: http.StatusUnprocessableEntity, Code: "validation", Message: message}
}
