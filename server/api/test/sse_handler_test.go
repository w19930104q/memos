package test

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	apipb "github.com/usememos/memos/proto/gen/api"
	"github.com/usememos/memos/server/api"
	"github.com/usememos/memos/server/auth"
)

func TestSSEHandler_Authentication(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateRegularUser(ctx, "sse-user")
	require.NoError(t, err)

	token, _, err := auth.GenerateAccessTokenV2(
		user.ID,
		user.Username,
		string(user.Role),
		string(user.RowStatus),
		user.PasswordHash,
		[]byte(ts.Secret),
	)
	require.NoError(t, err)

	e := http.NewServeMux()
	api.RegisterSSERoutes(e, ts.Service.SSEHub, ts.Store, ts.Secret)

	t.Run("no token returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/sse", nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("invalid token returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/sse", nil)
		req.Header.Set("Authorization", "Bearer invalid-token")
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("valid token returns 200 and stream", func(t *testing.T) {
		// Use a cancellable context so we can close the SSE connection after
		// confirming the headers, preventing the handler's event loop from
		// blocking the test indefinitely.
		reqCtx, cancel := context.WithCancel(context.Background())
		defer cancel()
		req := httptest.NewRequest(http.MethodGet, "/api/sse", nil).WithContext(reqCtx)
		req.Header.Set("Authorization", "Bearer "+token)
		rec := httptest.NewRecorder()
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.ServeHTTP(rec, req)
		}()
		// Cancel the context to signal client disconnect, which exits the SSE loop.
		cancel()
		<-done
		require.Equal(t, http.StatusOK, rec.Code)
		require.Equal(t, "text/event-stream", rec.Header().Get("Content-Type"))
	})

	t.Run("token in query param returns 401", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/api/sse?token="+token, nil)
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, req)
		require.Equal(t, http.StatusUnauthorized, rec.Code)
	})

	t.Run("valid token streams initial comment and event", func(t *testing.T) {
		server := httptest.NewTestServer(t, e)
		client := server.Client()

		reqCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/api/sse", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)

		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

		reader := bufio.NewReader(resp.Body)
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, ": connected\n", line)
		line, err = reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, "\n", line)

		_, err = ts.Service.CreateMemo(ts.CreateUserContext(ctx, user.ID), &apipb.CreateMemoRequest{
			MemoId: "streamed",
			Memo: &apipb.Memo{
				Content:    "streamed memo",
				Visibility: apipb.Visibility_PUBLIC,
			},
		})
		require.NoError(t, err)

		line, err = reader.ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, line, "id: 1")
		line, err = reader.ReadString('\n')
		require.NoError(t, err)
		require.Contains(t, line, `"type":"memo.changed"`)
		line, err = reader.ReadString('\n')
		require.NoError(t, err)
		require.Equal(t, "\n", line)
	})

	t.Run("hub close disconnects stream", func(t *testing.T) {
		server := httptest.NewTestServer(t, e)
		client := server.Client()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/api/sse", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)

		resp, err := client.Do(req) //nolint:bodyclose // Body is closed after verifying the SSE stream disconnects.
		if err != nil {
			t.Fatal(err)
		}
		body := resp.Body
		defer body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

		ts.Service.SSEHub.Close()

		done := make(chan error, 1)
		go func() {
			_, err := io.ReadAll(body)
			done <- err
		}()

		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("SSE stream did not close after hub close")
		}
	})
}

func TestSSEHandler_LastEventIDReplay(t *testing.T) {
	ctx := context.Background()
	ts := NewTestService(t)
	defer ts.Cleanup()

	user, err := ts.CreateRegularUser(ctx, "sse-replay-user")
	require.NoError(t, err)

	token, _, err := auth.GenerateAccessTokenV2(
		user.ID,
		user.Username,
		string(user.Role),
		string(user.RowStatus),
		user.PasswordHash,
		[]byte(ts.Secret),
	)
	require.NoError(t, err)

	e := http.NewServeMux()
	api.RegisterSSERoutes(e, ts.Service.SSEHub, ts.Store, ts.Secret)

	// Publish 3 events before connecting: Memo, Space, Memo.
	uctx := ts.CreateUserContext(ctx, user.ID)
	_, err = ts.Service.CreateMemo(uctx, &apipb.CreateMemoRequest{
		MemoId: "replay-memo-1",
		Memo:   &apipb.Memo{Content: "replay memo 1", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)
	_, err = ts.Service.CreateSpace(uctx, &apipb.CreateSpaceRequest{
		SpaceId: "replay-space",
		Space:   &apipb.Space{Title: "Replay Space"},
	})
	require.NoError(t, err)
	_, err = ts.Service.CreateMemo(uctx, &apipb.CreateMemoRequest{
		MemoId: "replay-memo-2",
		Memo:   &apipb.Memo{Content: "replay memo 2", Visibility: apipb.Visibility_PUBLIC},
	})
	require.NoError(t, err)

	t.Run("Last-Event-ID replays missed events", func(t *testing.T) {
		server := httptest.NewTestServer(t, e)
		client := server.Client()

		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/api/sse", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Last-Event-ID", "1")

		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)

		reader := bufio.NewReader(resp.Body)
		// Skip connected comment.
		readSSELine(t, reader) // ": connected"
		readSSELine(t, reader) // "" (blank)

		// Should replay seq 2 (space.changed).
		idLine := readSSELine(t, reader)
		require.Equal(t, "id: 2", strings.TrimSpace(idLine))
		dataLine := readSSELine(t, reader)
		require.Contains(t, dataLine, `"type":"space.changed"`)
		require.Contains(t, dataLine, `"seq":2`)
		readSSELine(t, reader) // blank

		// Should replay seq 3 (memo.changed).
		idLine = readSSELine(t, reader)
		require.Equal(t, "id: 3", strings.TrimSpace(idLine))
		dataLine = readSSELine(t, reader)
		require.Contains(t, dataLine, `"type":"memo.changed"`)
		require.Contains(t, dataLine, `"seq":3`)
	})

	t.Run("Last-Event-ID when already caught up sends caught-up", func(t *testing.T) {
		server := httptest.NewTestServer(t, e)
		client := server.Client()

		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/api/sse", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Last-Event-ID", "3") // Already at latest.

		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)

		reader := bufio.NewReader(resp.Body)
		readSSELine(t, reader) // ": connected"
		readSSELine(t, reader) // blank

		idLine := readSSELine(t, reader)
		require.Equal(t, "id: 3", strings.TrimSpace(idLine))
		dataLine := readSSELine(t, reader)
		require.Contains(t, dataLine, `"type":"server.caught-up"`)
	})

	t.Run("Last-Event-ID too old sends reset", func(t *testing.T) {
		server := httptest.NewTestServer(t, e)
		client := server.Client()

		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/api/sse", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Last-Event-ID", fmt.Sprintf("%d", 0)) // seq 0 predates any event.

		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)

		reader := bufio.NewReader(resp.Body)
		readSSELine(t, reader) // ": connected"
		readSSELine(t, reader) // blank

		idLine := readSSELine(t, reader)
		require.Equal(t, "id: 3", strings.TrimSpace(idLine))
		dataLine := readSSELine(t, reader)
		require.Contains(t, dataLine, `"type":"server.reset"`)
	})

	t.Run("No Last-Event-ID streams normally (backward compat)", func(t *testing.T) {
		server := httptest.NewTestServer(t, e)
		client := server.Client()

		reqCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, server.URL+"/api/sse", nil)
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+token)
		// No Last-Event-ID header.

		resp, err := client.Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)

		reader := bufio.NewReader(resp.Body)
		readSSELine(t, reader) // ": connected"
		readSSELine(t, reader) // blank

		// Publish a new event; it should arrive with a sequence.
		_, err = ts.Service.CreateMemo(uctx, &apipb.CreateMemoRequest{
			MemoId: "backward-compat-memo",
			Memo:   &apipb.Memo{Content: "backward compat", Visibility: apipb.Visibility_PUBLIC},
		})
		require.NoError(t, err)

		idLine := readSSELine(t, reader)
		require.Equal(t, "id: 4", strings.TrimSpace(idLine))
		dataLine := readSSELine(t, reader)
		require.Contains(t, dataLine, `"type":"memo.changed"`)
		require.Contains(t, dataLine, `"seq":4`)
	})
}

func readSSELine(t *testing.T, reader *bufio.Reader) string {
	t.Helper()
	line, err := reader.ReadString('\n')
	require.NoError(t, err)
	return line
}
