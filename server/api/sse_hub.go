package api

import (
	"fmt"
	"sync"
)

const (
	sseClientEventBufferSize   = 32
	sseHistoryCapacity         = 256
	memoChangedSSEFramePrefix  = "data: {\"type\":\"memo.changed\""
	spaceChangedSSEFramePrefix = "data: {\"type\":\"space.changed\""
)

// sseHistoryEntry records a published event for replay on reconnect.
type sseHistoryEntry struct {
	seq   uint64
	frame []byte
}

// SSEClient represents a single SSE connection.
type SSEClient struct {
	events  chan []byte
	done    chan struct{}
	lastSeq uint64
}

// SSEHub manages SSE client connections and broadcasts events.
// It maintains a monotonically increasing sequence number and a
// bounded history ring buffer so reconnecting clients can catch up
// on missed events without a full refresh.
// It is safe for concurrent use.
type SSEHub struct {
	mu         sync.RWMutex
	clients    map[*SSEClient]struct{}
	closed     bool
	seq        uint64
	history    []sseHistoryEntry
	historyIdx int
}

// NewSSEHub creates a new SSE hub.
func NewSSEHub() *SSEHub {
	return &SSEHub{
		clients: make(map[*SSEClient]struct{}, 16),
		history: make([]sseHistoryEntry, sseHistoryCapacity),
	}
}

// CurrentSeq returns the latest published sequence number.
func (h *SSEHub) CurrentSeq() uint64 {
	h.mu.RLock()
	defer h.mu.RUnlock()
	return h.seq
}

// Subscribe registers a new client and returns it.
// The caller must call Unsubscribe when done.
func (h *SSEHub) Subscribe() *SSEClient {
	return h.SubscribeWithLastSeq(0)
}

// SubscribeWithLastSeq registers a new client that last saw the given
// sequence number. A lastSeq of 0 means no prior sequence is known.
func (h *SSEHub) SubscribeWithLastSeq(lastSeq uint64) *SSEClient {
	c := &SSEClient{
		lastSeq: lastSeq,
		events:  make(chan []byte, sseClientEventBufferSize),
		done:    make(chan struct{}),
	}
	h.mu.Lock()
	if h.closed {
		close(c.done)
		close(c.events)
	} else {
		h.clients[c] = struct{}{}
	}
	h.mu.Unlock()
	return c
}

// Unsubscribe removes a client and closes its channels.
func (h *SSEHub) Unsubscribe(c *SSEClient) {
	h.mu.Lock()
	_, ok := h.clients[c]
	if ok {
		delete(h.clients, c)
		close(c.done)
		close(c.events)
	}
	h.mu.Unlock()
}

// Close disconnects all subscribed SSE clients.
func (h *SSEHub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	h.closed = true
	for c := range h.clients {
		delete(h.clients, c)
		close(c.done)
		close(c.events)
	}
}

// publishMemoChanged tells connected clients to refresh memo-backed caches.
// The published frame includes an id: field with the sequence number for
// standards-compliant Last-Event-ID reconnection.
func (h *SSEHub) publishMemoChanged() {
	h.publishEvent(memoChangedSSEFramePrefix)
}

// publishSpaceChanged tells connected clients to refresh Space-backed caches.
func (h *SSEHub) publishSpaceChanged() {
	h.publishEvent(spaceChangedSSEFramePrefix)
}

func (h *SSEHub) publishEvent(dataPrefix string) {
	h.mu.Lock()
	h.seq++
	seq := h.seq
	frame := buildSSEFrame(seq, dataPrefix)
	h.history[h.historyIdx] = sseHistoryEntry{seq: seq, frame: frame}
	h.historyIdx = (h.historyIdx + 1) % sseHistoryCapacity
	h.mu.Unlock()

	h.publish(frame)
}

func (h *SSEHub) publish(frame []byte) {
	var slowClients []*SSEClient
	h.mu.RLock()
	for c := range h.clients {
		select {
		case c.events <- frame:
		default:
			slowClients = append(slowClients, c)
		}
	}
	h.mu.RUnlock()

	for _, c := range slowClients {
		h.Unsubscribe(c)
	}
}

// HistorySince returns a copy of buffered history entries with sequence
// numbers greater than lastSeq, up to the current sequence. Returns nil
// if lastSeq is already at or past the current sequence, and an empty
// (non-nil) slice if the gap exceeds the history capacity.
func (h *SSEHub) HistorySince(lastSeq uint64) []sseHistoryEntry {
	h.mu.RLock()
	defer h.mu.RUnlock()

	if lastSeq >= h.seq {
		return nil
	}

	gap := h.seq - lastSeq
	if gap > sseHistoryCapacity {
		return []sseHistoryEntry{}
	}

	out := make([]sseHistoryEntry, 0, gap)
	for i := uint64(0); i < gap; i++ {
		seq := lastSeq + 1 + i
		idx := int((seq - 1) % sseHistoryCapacity)
		entry := h.history[idx]
		if entry.seq == seq && entry.frame != nil {
			out = append(out, entry)
		}
	}
	return out
}

// ResetFrame returns a server.reset frame with the current sequence number.
func (h *SSEHub) ResetFrame() []byte {
	h.mu.RLock()
	seq := h.seq
	h.mu.RUnlock()
	return buildSSEFrame(seq, "data: {\"type\":\"server.reset\"")
}

// CaughtUpFrame returns a server.caught-up frame with the current sequence number.
func (h *SSEHub) CaughtUpFrame() []byte {
	h.mu.RLock()
	seq := h.seq
	h.mu.RUnlock()
	return buildSSEFrame(seq, "data: {\"type\":\"server.caught-up\"")
}

// buildSSEFrame constructs an SSE frame with id and data fields.
// Format: "id: <seq>\ndata: {\"type\":\"...\",\"seq\":<seq>}\n\n"
func buildSSEFrame(seq uint64, dataLine string) []byte {
	return []byte(fmt.Sprintf("id: %d\n%s,\"seq\":%d}\n\n", seq, dataLine, seq))
}
