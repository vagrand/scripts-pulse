package api_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"progress_watcher/infra"
	"progress_watcher/internal/api"
	"progress_watcher/internal/config"
	"progress_watcher/internal/engine"
	"progress_watcher/internal/hub"
	"progress_watcher/internal/ingest"

	"github.com/coder/websocket"
	"github.com/golang-migrate/migrate/v4"
	_ "github.com/golang-migrate/migrate/v4/database/postgres"
	_ "github.com/golang-migrate/migrate/v4/source/file"
	"github.com/labstack/echo/v4"
	"gorm.io/gorm"
)

const (
	rootID = "10000000-0000-0000-0000-000000000001"
	midID  = "20000000-0000-0000-0000-000000000002"
	leafID = "30000000-0000-0000-0000-000000000003"
	sibID  = "40000000-0000-0000-0000-000000000004"
	event1 = "50000000-0000-0000-0000-000000000005"
	event2 = "60000000-0000-0000-0000-000000000006"
)

var (
	server  *httptest.Server
	db      *gorm.DB
	sockets *hub.Hub
	queue   *ingest.Queue
	admin   = "test-main-key"
	master  = "test-master-token"
)

func TestMain(m *testing.M) {
	dsn := fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s",
		env("DB_USER", "test_user"),
		env("DB_PASSWORD", "secret"),
		env("DB_HOST", "127.0.0.1"),
		env("DB_PORT", "54329"),
		env("DB_NAME", "progress_watcher"),
		env("DB_SSLMODE", "disable"),
	)
	if err := migrateUp(dsn); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		os.Exit(1)
	}
	opened, err := infra.Open(config.Config{
		DBUser: env("DB_USER", "test_user"), DBPassword: env("DB_PASSWORD", "secret"),
		DBHost: env("DB_HOST", "127.0.0.1"), DBPort: env("DB_PORT", "54329"),
		DBName: env("DB_NAME", "progress_watcher"), DBSSLMode: env("DB_SSLMODE", "disable"),
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "open: %v\n", err)
		os.Exit(1)
	}
	db = opened
	eng := &engine.Engine{DB: db, Now: time.Now}
	sockets = hub.New()
	queue = ingest.New(eng, sockets)
	e := echo.New()
	api.Register(e, api.Deps{
		Engine: eng, Hub: sockets, Queue: queue, MainKey: admin, MasterToken: master, TicketTTL: time.Minute,
	})
	server = httptest.NewServer(e)
	code := m.Run()
	server.Close()
	os.Exit(code)
}

func migrateUp(dsn string) error {
	sqlDB, err := openSQL(dsn)
	if err != nil {
		return err
	}
	defer sqlDB.Close()
	if _, err := sqlDB.Exec(`DROP SCHEMA public CASCADE; CREATE SCHEMA public;`); err != nil {
		return err
	}
	_, file, _, _ := runtime.Caller(0)
	dir := filepath.Join(filepath.Dir(file), "..", "..", "migrations")
	m, err := migrate.New("file://"+dir, dsn)
	if err != nil {
		return err
	}
	defer m.Close()
	if err := m.Up(); err != nil && err != migrate.ErrNoChange {
		return err
	}
	return nil
}

func TestUnknownPath(t *testing.T) {
	res, body := call(t, http.MethodGet, "/healthz", "", nil)
	if res != http.StatusOK || !strings.Contains(body, `"ok"`) {
		t.Fatalf("healthz %d %s", res, body)
	}
	res, body = call(t, http.MethodGet, "/readyz", "", nil)
	if res != http.StatusOK {
		t.Fatalf("readyz %d %s", res, body)
	}
	res, body = call(t, http.MethodGet, "/missing", "", nil)
	if res != http.StatusNotFound {
		t.Fatalf("status %d body %s", res, body)
	}
	if !strings.Contains(body, `"not_found"`) {
		t.Fatalf("body %s", body)
	}
}

func TestReadTokens(t *testing.T) {
	token := createReadToken(t, "dashboard")
	res, body := call(t, http.MethodGet, "/api/v1/processes", token, nil)
	if res != http.StatusOK {
		t.Fatalf("read token read %d %s", res, body)
	}
	res, body = call(t, http.MethodPost, "/api/v1/processes", token, map[string]any{
		"processId": "90000000-0000-0000-0000-000000000009", "status": "pending", "title": "Nope",
	})
	if res != http.StatusForbidden {
		t.Fatalf("read token ingest %d %s", res, body)
	}
	res, body = call(t, http.MethodGet, "/api/v1/processes", "unknown-token", nil)
	if res != http.StatusUnauthorized {
		t.Fatalf("unknown token %d %s", res, body)
	}
	conn := dialRaw(t, "/ws?token="+url.QueryEscape(token))
	defer conn.Close(websocket.StatusNormalClosure, "done")
	if readFrame(t, conn, 2*time.Second)["type"] != "ready" {
		t.Fatal("read token socket missing ready")
	}

	// Admin endpoints need the admin key and never leak token values.
	res, body = adminCall(t, http.MethodGet, "/api/v1/admin/read-tokens", "wrong")
	if res != http.StatusUnauthorized {
		t.Fatalf("admin wrong key %d %s", res, body)
	}
	res, body = adminCall(t, http.MethodGet, "/api/v1/admin/read-tokens", admin)
	if res != http.StatusOK || strings.Contains(body, token) {
		t.Fatalf("admin list %d %s", res, body)
	}
	var id float64
	for _, item := range decode(t, body)["readTokens"].([]any) {
		if item.(map[string]any)["name"] == "dashboard" {
			id = item.(map[string]any)["id"].(float64)
		}
	}
	res, body = adminCall(t, http.MethodDelete, fmt.Sprintf("/api/v1/admin/read-tokens/%d", int(id)), admin)
	if res != http.StatusNoContent {
		t.Fatalf("revoke %d %s", res, body)
	}
	res, body = call(t, http.MethodGet, "/api/v1/processes", token, nil)
	if res != http.StatusUnauthorized {
		t.Fatalf("revoked token %d %s", res, body)
	}
}

func createReadToken(t *testing.T, name string) string {
	t.Helper()
	raw, _ := json.Marshal(map[string]string{"name": name})
	req, err := http.NewRequest(http.MethodPost, server.URL+"/api/v1/admin/read-tokens", bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Main-Api-Key", admin)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	if res.StatusCode != http.StatusCreated {
		t.Fatalf("create read token %d %s", res.StatusCode, body)
	}
	return decode(t, string(body))["token"].(string)
}

func adminCall(t *testing.T, method, path, key string) (int, string) {
	t.Helper()
	req, err := http.NewRequest(method, server.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("X-Main-Api-Key", key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(body)
}

func TestFlow(t *testing.T) {
	ingest, read := master, master

	res, body := call(t, http.MethodPost, "/api/v1/processes", "wrong-token", map[string]any{
		"processId": rootID, "status": "in_progress", "title": "Root",
	})
	if res != http.StatusUnauthorized {
		t.Fatalf("wrong token status %d %s", res, body)
	}

	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"processId": leafID, "parentProcessId": "99999999-9999-9999-9999-999999999999",
		"status": "in_progress", "title": "Missing parent",
	})
	if res != http.StatusUnprocessableEntity {
		t.Fatalf("unknown parent %d %s", res, body)
	}

	var logs bytes.Buffer
	slog.SetDefault(slog.New(slog.NewJSONHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil))) })

	tree := map[string]any{
		"eventId": event1, "processId": rootID, "status": "in_progress", "title": "Root", "progress": 1,
		"subprocesses": []any{
			map[string]any{
				"processId": midID, "status": "in_progress", "title": "Mid", "progress": 1,
				"subprocesses": []any{
					map[string]any{
						"processId": leafID, "status": "in_progress", "title": "Leaf", "progress": 40,
						"labels": []map[string]any{{"name": "alpha"}},
					},
				},
			},
			map[string]any{"processId": sibID, "status": "done", "title": "Sib", "progress": 5},
		},
	}
	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, tree)
	if res != http.StatusAccepted {
		t.Fatalf("ingest %d %s", res, body)
	}
	if strings.Contains(logs.String(), ingest) {
		t.Fatal("ingest log contains the token")
	}
	waitIngest(t)
	payload := decode(t, body)
	if payload["accepted"] != true || payload["processId"] != rootID {
		t.Fatalf("ingest payload %#v", payload)
	}

	view := getProcess(t, read, rootID+"?tree=1")
	if view["status"] != "in_progress" || num(view["progress"]) != 70 {
		t.Fatalf("root rollup %#v", view)
	}
	labels := labelNames(view["labels"])
	if len(labels) != 1 || labels[0] != "alpha" {
		t.Fatalf("root labels %#v", view["labels"])
	}
	counters := view["counters"].(map[string]any)
	if num(counters["total"]) != 2 || num(counters["in_progress"]) != 1 || num(counters["done"]) != 1 {
		t.Fatalf("counters %#v", counters)
	}

	listed := getJSON(t, read, "/api/v1/processes?labelName=alpha")
	processes := listed["processes"].([]any)
	if len(processes) != 1 || processes[0].(map[string]any)["processId"] != rootID {
		t.Fatalf("tag search %#v", listed)
	}

	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"processId": leafID, "status": "in_progress", "title": "Leaf", "progress": 40, "labels": []map[string]any{{"name": "beta"}},
	})
	if res != http.StatusAccepted {
		t.Fatalf("add label %d %s", res, body)
	}
	waitIngest(t)
	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"processId": leafID, "status": "in_progress", "title": "Leaf", "progress": 40, "labels": []map[string]any{},
	})
	if res != http.StatusAccepted {
		t.Fatalf("empty labels %d %s", res, body)
	}
	waitIngest(t)
	view = getProcess(t, read, rootID)
	labels = labelNames(view["labels"])
	if strings.Join(labels, ",") != "alpha,beta" {
		t.Fatalf("labels after union %#v", labels)
	}

	ticket := issueTicket(t, read, nil)
	conn := dial(t, ticket)
	defer conn.Close(websocket.StatusNormalClosure, "done")
	if readFrame(t, conn, 2*time.Second)["type"] != "ready" {
		t.Fatal("missing ready")
	}
	if readFrame(t, conn, 2*time.Second)["type"] != "snapshot" {
		t.Fatal("missing snapshot")
	}

	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"eventId": event2, "processId": leafID, "status": "done", "title": "Leaf", "progress": 10,
	})
	if res != http.StatusAccepted {
		t.Fatalf("finish leaf %d %s", res, body)
	}
	waitIngest(t)
	frame := readFrame(t, conn, 2*time.Second)
	if frame["type"] != "update" {
		t.Fatalf("frame %#v", frame)
	}
	nodes := frame["nodes"].([]any)
	seen := map[string]bool{}
	for _, raw := range nodes {
		node := raw.(map[string]any)
		seen[node["processId"].(string)] = true
	}
	if !seen[leafID] || !seen[midID] || !seen[rootID] {
		t.Fatalf("update nodes %#v", nodes)
	}
	treeFrame, _ := frame["tree"].(map[string]any)
	if treeFrame["processId"] != rootID {
		t.Fatalf("update tree %#v", frame["tree"])
	}
	children, _ := treeFrame["children"].([]any)
	if len(children) == 0 {
		t.Fatalf("update tree has no children %#v", treeFrame)
	}
	view = getProcess(t, read, rootID)
	if view["status"] != "done" || num(view["progress"]) != 100 {
		t.Fatalf("finished root %#v", view)
	}

	before := eventTotal(t, read, leafID)
	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"eventId": event2, "processId": leafID, "status": "done", "title": "Leaf", "progress": 10,
	})
	if res != http.StatusAccepted {
		t.Fatalf("duplicate %d %s", res, body)
	}
	waitIngest(t)
	if eventTotal(t, read, leafID) != before {
		t.Fatal("duplicate wrote another event")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	if _, _, err := conn.Read(ctx); err == nil {
		t.Fatal("duplicate sent a websocket frame")
	}

	res, body = call(t, http.MethodGet, "/api/v1/processes", "wrong-token", nil)
	if res != http.StatusUnauthorized {
		t.Fatalf("wrong read token %d %s", res, body)
	}
}

func TestSlowSubscriber(t *testing.T) {
	ingest, read := master, master
	res, body := call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"processId": "70000000-0000-0000-0000-000000000007", "status": "in_progress", "title": "Slow", "progress": 1,
	})
	if res != http.StatusAccepted {
		t.Fatalf("seed %d %s", res, body)
	}
	waitIngest(t)
	conn := dial(t, issueTicket(t, read, nil))
	defer conn.Close(websocket.StatusNormalClosure, "done")
	closed := make(chan error, 1)
	go func() {
		for {
			_, _, err := conn.Read(context.Background())
			if err != nil {
				closed <- err
				return
			}
		}
	}()
	release := make(chan struct{})
	sockets.Slowdown = func() { <-release }
	defer func() {
		sockets.Slowdown = nil
		close(release)
	}()

	started := time.Now()
	for i := 0; i < 40; i++ {
		res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
			"processId": "70000000-0000-0000-0000-000000000007", "status": "in_progress", "title": "Slow", "progress": i + 1,
		})
		if res != http.StatusAccepted {
			t.Fatalf("post %d: %d %s", i, res, body)
		}
	}
	if time.Since(started) > 8*time.Second {
		t.Fatalf("posts waited for the subscriber: %s", time.Since(started))
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("slow subscriber was not closed")
	}
}

func TestCleanup(t *testing.T) {
	ingest, read := master, master
	old := time.Now().Add(-48 * time.Hour).Unix()
	res, body := call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"processId": "80000000-0000-0000-0000-000000000008", "status": "done", "title": "Old", "progress": 100,
		"endTs": old, "labels": []map[string]any{{"name": "stale"}},
	})
	if res != http.StatusAccepted {
		t.Fatalf("old tree %d %s", res, body)
	}
	waitIngest(t)
	res, body = call(t, http.MethodPost, "/api/v1/processes", ingest, map[string]any{
		"processId": "80000000-0000-0000-0000-000000000009", "status": "in_progress", "title": "Live", "progress": 3,
	})
	if res != http.StatusAccepted {
		t.Fatalf("live tree %d %s", res, body)
	}
	waitIngest(t)
	if err := db.Exec(`UPDATE process_events SET received_at = NOW() - INTERVAL '48 hours' WHERE process_id = ?`, "80000000-0000-0000-0000-000000000008").Error; err != nil {
		t.Fatal(err)
	}
	eng := &engine.Engine{DB: db, Now: time.Now}
	result, err := eng.Cleanup(context.Background(), time.Hour, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if result.Trees < 1 || result.Events < 1 {
		t.Fatalf("cleanup %#v", result)
	}
	res, _ = call(t, http.MethodGet, "/api/v1/processes/80000000-0000-0000-0000-000000000008", read, nil)
	if res != http.StatusNotFound {
		t.Fatalf("finished tree remained %d", res)
	}
	res, _ = call(t, http.MethodGet, "/api/v1/processes/80000000-0000-0000-0000-000000000009", read, nil)
	if res != http.StatusOK {
		t.Fatalf("live tree removed %d", res)
	}
}

func waitIngest(t *testing.T) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if queue.Pending() == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("ingest queue did not drain")
}

func labelNames(raw any) []string {
	items, _ := raw.([]any)
	names := make([]string, 0, len(items))
	for _, item := range items {
		row, _ := item.(map[string]any)
		names = append(names, row["name"].(string))
	}
	return names
}

func getProcess(t *testing.T, token, path string) map[string]any {
	t.Helper()
	return getJSON(t, token, "/api/v1/processes/"+path)
}

func getJSON(t *testing.T, token, path string) map[string]any {
	t.Helper()
	res, body := call(t, http.MethodGet, path, token, nil)
	if res != http.StatusOK {
		t.Fatalf("GET %s %d %s", path, res, body)
	}
	return decode(t, body)
}

func eventTotal(t *testing.T, token, processID string) float64 {
	t.Helper()
	page := getJSON(t, token, "/api/v1/processes/"+processID+"/events")
	return num(page["pagination"].(map[string]any)["total"])
}

func issueTicket(t *testing.T, token string, processID *string) string {
	t.Helper()
	body := map[string]any{}
	if processID != nil {
		body["processId"] = *processID
	}
	res, raw := call(t, http.MethodPost, "/api/v1/ws-tickets", token, body)
	if res != http.StatusOK {
		t.Fatalf("ticket %d %s", res, raw)
	}
	return decode(t, raw)["ticket"].(string)
}

func dial(t *testing.T, ticket string) *websocket.Conn {
	t.Helper()
	return dialRaw(t, "/ws?ticket="+ticket)
}

func dialRaw(t *testing.T, path string) *websocket.Conn {
	t.Helper()
	target := "ws" + strings.TrimPrefix(server.URL, "http") + path
	conn, _, err := websocket.Dial(context.Background(), target, nil)
	if err != nil {
		t.Fatal(err)
	}
	return conn
}

func readFrame(t *testing.T, conn *websocket.Conn, wait time.Duration) map[string]any {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	_, data, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatal(err)
	}
	return payload
}

func call(t *testing.T, method, path, bearer string, payload any) (int, string) {
	t.Helper()
	var reader io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		reader = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, server.URL+path, reader)
	if err != nil {
		t.Fatal(err)
	}
	if payload != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	} else if method != http.MethodGet || strings.HasPrefix(path, "/api/") {
		req.Header.Set("X-Main-Api-Key", admin)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	return res.StatusCode, string(raw)
}

func decode(t *testing.T, raw string) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err, raw)
	}
	return payload
}

func stringList(value any) []string {
	items, _ := value.([]any)
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = item.(string)
	}
	return out
}

func num(value any) float64 {
	switch n := value.(type) {
	case float64:
		return n
	case int:
		return float64(n)
	default:
		return -1
	}
}

func TestStaleInProgressClosesAsAutoDone(t *testing.T) {
	id := "90000000-0000-0000-0000-000000000091"
	child := "90000000-0000-0000-0000-000000000092"
	res, body := call(t, http.MethodPost, "/api/v1/processes", master, map[string]any{
		"processId": id, "status": "in_progress", "title": "Stale root", "progress": 10,
		"subprocesses": []map[string]any{{
			"processId": child, "status": "in_progress", "title": "Stale child", "progress": 20,
		}},
	})
	if res != http.StatusAccepted {
		t.Fatalf("ingest %d %s", res, body)
	}
	waitIngest(t)
	if err := db.Exec(`UPDATE processes SET updated_at = NOW() - INTERVAL '10 seconds' WHERE process_id IN ?`, []string{id, child}).Error; err != nil {
		t.Fatal(err)
	}
	eng := &engine.Engine{DB: db, Now: time.Now}
	closed, err := eng.CloseStale(context.Background(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if len(closed) != 1 || closed[0].Roots[0] != id {
		t.Fatalf("closed %#v", closed)
	}
	view := getJSON(t, master, "/api/v1/processes/"+id+"?tree=1")
	if view["status"] != "auto_done" {
		t.Fatalf("root %#v", view)
	}
	children, _ := view["children"].([]any)
	if len(children) != 1 {
		t.Fatalf("children %#v", view["children"])
	}
	leaf, _ := children[0].(map[string]any)
	if leaf["status"] != "auto_done" {
		t.Fatalf("child %#v", leaf)
	}
}

func TestAutoDoneReopensOnActiveUpdate(t *testing.T) {
	root := "91000000-0000-0000-0000-000000000091"
	child := "91000000-0000-0000-0000-000000000092"
	res, body := call(t, http.MethodPost, "/api/v1/processes", master, map[string]any{
		"processId": root, "status": "in_progress", "title": "Reopen root", "progress": 10,
		"subprocesses": []map[string]any{{
			"processId": child, "status": "in_progress", "title": "Reopen child", "progress": 20,
		}},
	})
	if res != http.StatusAccepted {
		t.Fatalf("ingest %d %s", res, body)
	}
	waitIngest(t)
	if err := db.Exec(`UPDATE processes SET status = 'auto_done', end_ts = 1 WHERE process_id IN ?`, []string{root, child}).Error; err != nil {
		t.Fatal(err)
	}
	res, body = call(t, http.MethodPost, "/api/v1/processes", master, map[string]any{
		"processId": child, "status": "in_progress", "title": "Reopen child", "progress": 30,
	})
	if res != http.StatusAccepted {
		t.Fatalf("child update %d %s", res, body)
	}
	waitIngest(t)
	view := getJSON(t, master, "/api/v1/processes/"+root+"?tree=1")
	if view["status"] != "in_progress" || view["endTs"] != nil {
		t.Fatalf("parent stayed closed %#v", view)
	}
	children, _ := view["children"].([]any)
	leaf, _ := children[0].(map[string]any)
	if leaf["status"] != "in_progress" {
		t.Fatalf("child %#v", leaf)
	}

	if err := db.Exec(`UPDATE processes SET status = 'auto_done', end_ts = 2 WHERE process_id IN ?`, []string{root, child}).Error; err != nil {
		t.Fatal(err)
	}
	res, body = call(t, http.MethodPost, "/api/v1/processes", master, map[string]any{
		"processId": root, "status": "in_progress", "title": "Reopen root", "progress": 40,
	})
	if res != http.StatusAccepted {
		t.Fatalf("root update %d %s", res, body)
	}
	waitIngest(t)
	view = getJSON(t, master, "/api/v1/processes/"+root)
	if view["status"] != "in_progress" || view["endTs"] != nil {
		t.Fatalf("root stayed closed %#v", view)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

func openSQL(dsn string) (*sql.DB, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	if err := db.Ping(); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func TestProcessTTL(t *testing.T) {
	expiring := "93000000-0000-0000-0000-000000000001"
	child := "93000000-0000-0000-0000-000000000002"
	forever := "93000000-0000-0000-0000-000000000003"
	nullTTL := "93000000-0000-0000-0000-000000000004"
	running := "93000000-0000-0000-0000-000000000005"

	for _, ttl := range []any{0, 59, -5, 10*365*24*3600 + 1} {
		res, body := call(t, http.MethodPost, "/api/v1/processes", master, map[string]any{
			"processId": expiring, "status": "done", "title": "Bad ttl", "ttl": ttl,
		})
		if res != http.StatusUnprocessableEntity {
			t.Fatalf("ttl %v accepted: %d %s", ttl, res, body)
		}
	}
	for _, body := range []map[string]any{
		{"processId": expiring, "status": "done", "title": "Expiring", "ttl": 60,
			"subprocesses": []map[string]any{{"processId": child, "status": "done", "title": "Child"}}},
		{"processId": forever, "status": "done", "title": "No ttl"},
		{"processId": nullTTL, "status": "done", "title": "Null ttl", "ttl": nil},
		{"processId": running, "status": "in_progress", "title": "Still running", "ttl": 60},
	} {
		res, raw := call(t, http.MethodPost, "/api/v1/processes", master, body)
		if res != http.StatusAccepted {
			t.Fatalf("ingest %d %s", res, raw)
		}
	}
	waitIngest(t)

	if got := getJSON(t, master, "/api/v1/processes/"+expiring)["ttl"]; num(got) != 60 {
		t.Fatalf("ttl not stored: %v", got)
	}
	if got := getJSON(t, master, "/api/v1/processes/"+forever)["ttl"]; got != nil {
		t.Fatalf("ttl should be null: %v", got)
	}
	if eventTotal(t, master, expiring) == 0 {
		t.Fatal("expected history events before the cleanup")
	}

	// Right now nothing has expired.
	now := &engine.Engine{DB: db, Now: time.Now}
	if _, err := now.ExpireProcesses(context.Background()); err != nil {
		t.Fatal(err)
	}
	if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+expiring, master, nil); res != http.StatusOK {
		t.Fatalf("removed too early: %d", res)
	}

	// Two hours later the finished process with a ttl is removed together with its child.
	later := &engine.Engine{DB: db, Now: func() time.Time { return time.Now().Add(2 * time.Hour) }}
	if _, err := later.ExpireProcesses(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{expiring, child} {
		if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+id, master, nil); res != http.StatusNotFound {
			t.Fatalf("%s should be gone: %d", id, res)
		}
	}
	var events int64
	db.Raw(`SELECT COUNT(*) FROM process_events WHERE process_id IN ?`, []string{expiring, child}).Scan(&events)
	if events != 0 {
		t.Fatalf("events of expired processes remain: %d", events)
	}
	for _, id := range []string{forever, nullTTL, running} {
		if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+id, master, nil); res != http.StatusOK {
			t.Fatalf("%s must stay: %d", id, res)
		}
	}

	// The child of an expiring tree inherited the tree's ttl.
	if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+child, master, nil); res != http.StatusNotFound {
		t.Fatalf("child should be gone: %d", res)
	}
}

func TestTreeTTLAndAutoClose(t *testing.T) {
	root := "94000000-0000-0000-0000-000000000001"
	kid := "94000000-0000-0000-0000-000000000002"
	stale := "94000000-0000-0000-0000-000000000003"
	for _, body := range []map[string]any{
		{"processId": root, "status": "in_progress", "title": "Tree", "ttl": 60,
			"subprocesses": []map[string]any{{"processId": kid, "status": "in_progress", "title": "Kid"}}},
		{"processId": stale, "status": "in_progress", "title": "Will hang", "ttl": 300},
	} {
		if res, raw := call(t, http.MethodPost, "/api/v1/processes", master, body); res != http.StatusAccepted {
			t.Fatalf("ingest %d %s", res, raw)
		}
	}
	waitIngest(t)
	// A longer ttl on a subprocess spreads to the whole tree; a shorter one changes nothing.
	for _, ttl := range []int{3600, 120} {
		res, raw := call(t, http.MethodPost, "/api/v1/processes", master, map[string]any{
			"processId": kid, "parentProcessId": root, "status": "done", "title": "Kid", "ttl": ttl,
		})
		if res != http.StatusAccepted {
			t.Fatalf("ingest %d %s", res, raw)
		}
		waitIngest(t)
	}
	for _, id := range []string{root, kid} {
		if got := num(getJSON(t, master, "/api/v1/processes/"+id)["ttl"]); got != 3600 {
			t.Fatalf("%s ttl %v, want 3600", id, got)
		}
	}
	at := func(d time.Duration) *engine.Engine {
		return &engine.Engine{DB: db, Now: func() time.Time { return time.Now().Add(d) }}
	}
	if _, err := at(30 * time.Minute).ExpireProcesses(context.Background()); err != nil {
		t.Fatal(err)
	}
	if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+root, master, nil); res != http.StatusOK {
		t.Fatalf("tree removed before its ttl: %d", res)
	}
	if _, err := at(2 * time.Hour).ExpireProcesses(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{root, kid} {
		if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+id, master, nil); res != http.StatusNotFound {
			t.Fatalf("%s should be gone: %d", id, res)
		}
	}

	// A hung process is closed automatically; its ttl counts from that moment.
	// (This closes every other in_progress process too, so keep this test last.)
	closeAt := 10 * time.Minute
	if _, err := at(closeAt).CloseStale(context.Background(), 5*time.Minute); err != nil {
		t.Fatal(err)
	}
	if got := getJSON(t, master, "/api/v1/processes/"+stale)["status"]; got != "auto_done" {
		t.Fatalf("status %v, want auto_done", got)
	}
	if _, err := at(closeAt + 4*time.Minute).ExpireProcesses(context.Background()); err != nil {
		t.Fatal(err)
	}
	if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+stale, master, nil); res != http.StatusOK {
		t.Fatalf("removed before ttl counted from auto-close: %d", res)
	}
	if _, err := at(closeAt + 6*time.Minute).ExpireProcesses(context.Background()); err != nil {
		t.Fatal(err)
	}
	if res, _ := call(t, http.MethodGet, "/api/v1/processes/"+stale, master, nil); res != http.StatusNotFound {
		t.Fatalf("auto-closed process should expire: %d", res)
	}
}
