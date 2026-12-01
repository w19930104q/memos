package api

import (
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/usememos/memos/internal/httphandler"
	"github.com/usememos/memos/server/auth"
	"github.com/usememos/memos/store"
)

const (
	// sseHeartbeatInterval is the interval between heartbeat pings to keep the connection alive.
	sseHeartbeatInterval = 30 * time.Second
	sseConnectedComment  = ": connected\n\n"
	sseHeartbeatComment  = ": heartbeat\n\n"
)

// RegisterSSERoutes registers the SSE endpoint.
func RegisterSSERoutes(mux *http.ServeMux, hub *SSEHub, storeInstance *store.Store, secret string) {
	authenticator := auth.NewAuthenticator(storeInstance, secret)
	mux.Handle("/api/sse", httphandler.GET(httphandler.Func(func(w http.ResponseWriter, r *http.Request) error {
		return handleSSE(w, r, hub, authenticator)
	}), nil))
}

// handleSSE handles the SSE connection for live memo refresh.
// Authentication is done via Bearer token in the Authorization header.
// If a Last-Event-ID header is present, the server replays missed events
// from its history ring buffer before streaming live events.
func handleSSE(w http.ResponseWriter, r *http.Request, hub *SSEHub, authenticator *auth.Authenticator) error {
	// Authenticate the request.
	authHeader := r.Header.Get("Authorization")
	result := authenticator.Authenticate(r.Context(), authHeader)
	if result == nil {
		return httphandler.JSON(w, http.StatusUnauthorized, map[string]string{"error": "authentication required"})
	}
	userID := getSSEClientUserID(result)
	if userID == 0 {
		return httphandler.JSON(w, http.StatusUnauthorized, map[string]string{"error": "authentication required"})
	}

	// Parse Last-Event-ID for reconnection catch-up.
	lastSeq := parseLastEventID(r)

	// Set SSE headers.
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // Disable nginx buffering
	w.WriteHeader(http.StatusOK)

	var flusher http.Flusher
	if f, ok := w.(http.Flusher); ok {
		flusher = f
	}

	// Flush headers immediately.
	if flusher != nil {
		flusher.Flush()
	}

	// Subscribe to the hub.
	client := hub.SubscribeWithLastSeq(lastSeq)
	defer hub.Unsubscribe(client)

	ctx := r.Context()

	slog.Debug("SSE client connected", "userID", userID, "lastSeq", lastSeq)

	// Send an initial comment so clients and dev proxies observe the stream
	// immediately instead of waiting for the first heartbeat or data event.
	if _, err := io.WriteString(w, sseConnectedComment); err != nil {
		return nil
	}
	if flusher != nil {
		flusher.Flush()
	}

	// Replay missed events when the client provides a Last-Event-ID.
	if lastSeq > 0 {
		history := hub.HistorySince(lastSeq)
		if history == nil {
			// Already at or past the current sequence; send caught-up.
			frame := hub.CaughtUpFrame()
			if _, err := w.Write(frame); err != nil {
				return nil
			}
			if flusher != nil {
				flusher.Flush()
			}
		} else if len(history) == 0 {
			// Gap too large for the history buffer; request full refresh.
			frame := hub.ResetFrame()
			if _, err := w.Write(frame); err != nil {
				return nil
			}
			if flusher != nil {
				flusher.Flush()
			}
		} else {
			// Replay buffered events in order.
			for _, entry := range history {
				if _, err := w.Write(entry.frame); err != nil {
					return nil
				}
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}

	// Heartbeats are only needed after a period with no event data.
	heartbeat := time.NewTimer(sseHeartbeatInterval)
	defer heartbeat.Stop()

	for {
		// Prefer a hub-initiated disconnect over draining buffered events.
		select {
		case <-client.done:
			return nil
		default:
		}

		select {
		case <-ctx.Done():
			// Client disconnected.
			slog.Debug("SSE client disconnected", "userID", userID)
			return nil

		case <-client.done:
			return nil

		case frame, ok := <-client.events:
			if !ok {
				// Channel closed, client was unsubscribed.
				return nil
			}
			if _, err := w.Write(frame); err != nil {
				return nil
			}
			if flusher != nil {
				flusher.Flush()
			}
			resetSSETimer(heartbeat)

		case <-heartbeat.C:
			// Send a heartbeat comment to keep the connection alive.
			if _, err := io.WriteString(w, sseHeartbeatComment); err != nil {
				return nil
			}
			if flusher != nil {
				flusher.Flush()
			}
			resetSSETimer(heartbeat)
		}
	}
}

func resetSSETimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(sseHeartbeatInterval)
}

func getSSEClientUserID(result *auth.AuthResult) int32 {
	if result == nil {
		return 0
	}
	if result.Claims != nil {
		return result.Claims.UserID
	}
	if result.User != nil {
		return result.User.ID
	}
	return 0
}

// parseLastEventID extracts a sequence number from the Last-Event-ID header.
// Returns 0 if the header is absent or unparseable.
func parseLastEventID(r *http.Request) uint64 {
	v := r.Header.Get("Last-Event-ID")
	if v == "" {
		return 0
	}
	n, err := strconv.ParseUint(v, 10, 64)
	if err != nil {
		return 0
	}
	return n
}
