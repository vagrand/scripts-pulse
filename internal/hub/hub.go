package hub

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"progress_watcher/internal/engine"

	"github.com/coder/websocket"
)

type Client struct {
	ProcessID string
	Ancestors map[string]struct{}
	conn      *websocket.Conn
	send      chan []byte
	dead      atomic.Bool
	once      sync.Once
}

type Hub struct {
	mu        sync.Mutex
	clients   map[*Client]struct{}
	Buffer    int
	PingEvery time.Duration
	PongWait  time.Duration
	// Slowdown runs before each socket write. Tests use it to imitate a client
	// that does not drain the connection, so the outbound buffer can overflow.
	Slowdown func()
}

func New() *Hub {
	return &Hub{
		clients:   map[*Client]struct{}{},
		Buffer:    32,
		PingEvery: 20 * time.Second,
		PongWait:  40 * time.Second,
	}
}

func (h *Hub) Add(conn *websocket.Conn, processID string, ancestors []string) *Client {
	set := map[string]struct{}{}
	for _, id := range ancestors {
		set[id] = struct{}{}
	}
	client := &Client{
		ProcessID: processID,
		Ancestors: set,
		conn:      conn,
		send:      make(chan []byte, h.Buffer),
	}
	h.mu.Lock()
	h.clients[client] = struct{}{}
	h.mu.Unlock()
	go h.writeLoop(client)
	return client
}

func (h *Hub) Remove(client *Client) {
	h.mu.Lock()
	delete(h.clients, client)
	h.mu.Unlock()
	client.kill()
}

func (h *Hub) PublishTree(tree engine.ProcessView, nodes []engine.NodeChange, ts int64) {
	if len(nodes) == 0 {
		return
	}
	body, err := json.Marshal(map[string]any{
		"type":  "update",
		"tree":  tree,
		"nodes": publicNodes(nodes),
		"ts":    ts,
	})
	if err != nil {
		return
	}
	h.mu.Lock()
	list := make([]*Client, 0)
	for client := range h.clients {
		if client.wants(nodes) {
			list = append(list, client)
		}
	}
	h.mu.Unlock()
	for _, client := range list {
		client.trySend(body, func() { h.Remove(client) })
	}
}

func (c *Client) wants(nodes []engine.NodeChange) bool {
	if c.ProcessID == "" {
		return true
	}
	for _, node := range nodes {
		if node.ProcessID == c.ProcessID {
			return true
		}
		if _, ok := c.Ancestors[node.ProcessID]; ok {
			return true
		}
		for _, ancestor := range node.AncestorIDs {
			if ancestor == c.ProcessID {
				return true
			}
		}
	}
	return false
}

func (c *Client) trySend(body []byte, onOverflow func()) {
	if c.dead.Load() {
		return
	}
	select {
	case c.send <- body:
	default:
		onOverflow()
	}
}

func (c *Client) kill() {
	c.once.Do(func() {
		c.dead.Store(true)
		_ = c.conn.Close(websocket.StatusPolicyViolation, "closed")
	})
}

func (h *Hub) writeLoop(c *Client) {
	ticker := time.NewTicker(h.PingEvery)
	defer ticker.Stop()
	defer h.drop(c)
	for {
		select {
		case msg, ok := <-c.send:
			if !ok {
				return
			}
			if h.Slowdown != nil {
				h.Slowdown()
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			err := c.conn.Write(ctx, websocket.MessageText, msg)
			cancel()
			if err != nil {
				return
			}
		case <-ticker.C:
			ctx, cancel := context.WithTimeout(context.Background(), h.PongWait)
			err := c.conn.Ping(ctx)
			cancel()
			if err != nil {
				return
			}
			ping, _ := json.Marshal(map[string]string{"type": "ping"})
			ctx, cancel = context.WithTimeout(context.Background(), 5*time.Second)
			err = c.conn.Write(ctx, websocket.MessageText, ping)
			cancel()
			if err != nil {
				return
			}
		}
	}
}

func (h *Hub) drop(c *Client) {
	h.mu.Lock()
	delete(h.clients, c)
	h.mu.Unlock()
	c.kill()
}

func publicNodes(nodes []engine.NodeChange) []map[string]any {
	out := make([]map[string]any, len(nodes))
	for i, node := range nodes {
		out[i] = map[string]any{
			"processId":       node.ProcessID,
			"parentProcessId": node.ParentProcessID,
			"status":          node.Status,
			"progress":        node.Progress,
			"endTs":           node.EndTs,
			"counters":        node.Counters,
		}
	}
	return out
}

func WriteJSON(conn *websocket.Conn, payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, body)
}
