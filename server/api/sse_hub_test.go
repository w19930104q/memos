package api

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustReceive(t *testing.T, ch <-chan []byte, within time.Duration) []byte {
	t.Helper()
	select {
	case data, ok := <-ch:
		require.True(t, ok, "SSE event channel closed before an event arrived")
		return data
	case <-time.After(within):
		t.Fatal("timed out waiting for SSE event")
		return nil
	}
}

func mustNotReceive(t *testing.T, ch <-chan []byte, within time.Duration) {
	t.Helper()
	select {
	case data, ok := <-ch:
		if ok {
			t.Fatalf("unexpected SSE event received: %s", data)
		}
	case <-time.After(within):
	}
}

func TestSSEHubSubscribeUnsubscribe(t *testing.T) {
	hub := NewSSEHub()
	client := hub.Subscribe()
	require.NotNil(t, client)
	require.NotNil(t, client.events)

	hub.Unsubscribe(client)

	_, ok := <-client.events
	assert.False(t, ok, "event channel should be closed after unsubscribe")
	_, ok = <-client.done
	assert.False(t, ok, "done channel should be closed after unsubscribe")
}

func TestSSEHubClose(t *testing.T) {
	hub := NewSSEHub()
	first := hub.Subscribe()
	second := hub.Subscribe()

	hub.Close()
	hub.Close()

	for _, ch := range []chan []byte{first.events, second.events} {
		_, ok := <-ch
		assert.False(t, ok, "event channel should be closed after hub close")
	}
	for _, ch := range []chan struct{}{first.done, second.done} {
		_, ok := <-ch
		assert.False(t, ok, "done channel should be closed after hub close")
	}

	late := hub.Subscribe()
	_, ok := <-late.events
	assert.False(t, ok, "late subscriber should be closed immediately")
	hub.publishMemoChanged()
}

func TestSSEHubPublishMemoChangedBroadcastsToSubscribers(t *testing.T) {
	hub := NewSSEHub()
	first := hub.Subscribe()
	defer hub.Unsubscribe(first)
	second := hub.Subscribe()
	defer hub.Unsubscribe(second)

	hub.publishMemoChanged()

	for _, client := range []*SSEClient{first, second} {
		frame := string(mustReceive(t, client.events, time.Second))
		assert.Contains(t, frame, `"type":"memo.changed"`)
		assert.Contains(t, frame, `"seq":1`)
		assert.Contains(t, frame, "id: 1\n")
	}
}

func TestSSEHubPublishSpaceChangedBroadcastsDistinctFrame(t *testing.T) {
	hub := NewSSEHub()
	first := hub.Subscribe()
	defer hub.Unsubscribe(first)
	second := hub.Subscribe()
	defer hub.Unsubscribe(second)

	hub.publishSpaceChanged()

	for _, client := range []*SSEClient{first, second} {
		frame := string(mustReceive(t, client.events, time.Second))
		assert.Contains(t, frame, `"type":"space.changed"`)
		assert.Contains(t, frame, `"seq":1`)
		assert.NotContains(t, frame, `"type":"memo.changed"`)
	}
}

func TestSSEHubSlowClientIsDisconnected(t *testing.T) {
	hub := NewSSEHub()
	slow := hub.Subscribe()
	defer hub.Unsubscribe(slow)

	for range sseClientEventBufferSize + 1 {
		hub.publishMemoChanged()
	}

	select {
	case <-slow.done:
	default:
		t.Fatal("slow client should be disconnected after its event buffer fills")
	}

	received := 0
	for range slow.events {
		received++
	}
	assert.Equal(t, sseClientEventBufferSize, received)
}

func TestSSEHubConcurrentAccess(t *testing.T) {
	const (
		workers    = 16
		iterations = 100
	)
	hub := NewSSEHub()

	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			for range iterations {
				client := hub.Subscribe()
				hub.publishMemoChanged()
				select {
				case <-client.events:
				default:
				}
				hub.Unsubscribe(client)
			}
		})
	}
	wg.Wait()

	hub.mu.RLock()
	defer hub.mu.RUnlock()
	assert.Empty(t, hub.clients)
}

func TestSSEHubSequenceNumberIncrements(t *testing.T) {
	hub := NewSSEHub()
	require.Equal(t, uint64(0), hub.CurrentSeq())

	hub.publishMemoChanged()
	require.Equal(t, uint64(1), hub.CurrentSeq())

	hub.publishSpaceChanged()
	require.Equal(t, uint64(2), hub.CurrentSeq())

	hub.publishMemoChanged()
	require.Equal(t, uint64(3), hub.CurrentSeq())
}

func TestSSEHubSequenceAppearsInFrames(t *testing.T) {
	hub := NewSSEHub()
	client := hub.Subscribe()
	defer hub.Unsubscribe(client)

	hub.publishMemoChanged()
	frame := string(mustReceive(t, client.events, time.Second))
	assert.Contains(t, frame, "id: 1\n")
	assert.Contains(t, frame, `"seq":1`)

	hub.publishSpaceChanged()
	frame = string(mustReceive(t, client.events, time.Second))
	assert.Contains(t, frame, "id: 2\n")
	assert.Contains(t, frame, `"seq":2`)
}

func TestSSEHubHistorySince_ExactCatchUp(t *testing.T) {
	hub := NewSSEHub()

	// Publish 3 events.
	hub.publishMemoChanged()   // seq 1
	hub.publishSpaceChanged()  // seq 2
	hub.publishMemoChanged()   // seq 3

	// Client last saw seq 1; should get entries for seq 2 and 3.
	entries := hub.HistorySince(1)
	require.Len(t, entries, 2)
	assert.Equal(t, uint64(2), entries[0].seq)
	assert.Contains(t, string(entries[0].frame), `"type":"space.changed"`)
	assert.Equal(t, uint64(3), entries[1].seq)
	assert.Contains(t, string(entries[1].frame), `"type":"memo.changed"`)
}

func TestSSEHubHistorySince_AlreadyCaughtUp(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1

	entries := hub.HistorySince(1)
	assert.Nil(t, entries, "HistorySince should return nil when client is already at latest")
}

func TestSSEHubHistorySince_Zero(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1
	hub.publishMemoChanged() // seq 2

	entries := hub.HistorySince(0)
	require.Len(t, entries, 2)
	assert.Equal(t, uint64(1), entries[0].seq)
	assert.Equal(t, uint64(2), entries[1].seq)
}

func TestSSEHubHistorySince_GapTooLarge(t *testing.T) {
	hub := NewSSEHub()

	// Publish more events than the history capacity.
	for i := 0; i < sseHistoryCapacity+10; i++ {
		hub.publishMemoChanged()
	}

	// The oldest seq is now sseHistoryCapacity+10 - sseHistoryCapacity + 1 = 11.
	// Asking for seq 1 should fail.
	entries := hub.HistorySince(1)
	assert.Empty(t, entries, "HistorySince should return empty slice when gap exceeds capacity")
}

func TestSSEHubHistorySince_EmptyHub(t *testing.T) {
	hub := NewSSEHub()

	entries := hub.HistorySince(0)
	assert.Len(t, entries, 0)

	entries = hub.HistorySince(5)
	assert.Nil(t, entries)
}

func TestSSEHubResetFrame(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1

	frame := string(hub.ResetFrame())
	assert.Contains(t, frame, `"type":"server.reset"`)
	assert.Contains(t, frame, "id: 1\n")
}

func TestSSEHubCaughtUpFrame(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1

	frame := string(hub.CaughtUpFrame())
	assert.Contains(t, frame, `"type":"server.caught-up"`)
	assert.Contains(t, frame, "id: 1\n")
}

func TestSSEHubSubscribeWithLastSeq(t *testing.T) {
	hub := NewSSEHub()
	hub.publishMemoChanged() // seq 1
	hub.publishSpaceChanged() // seq 2

	client := hub.SubscribeWithLastSeq(1)
	defer hub.Unsubscribe(client)
	require.Equal(t, uint64(1), client.lastSeq)

	// Publish another event; client should receive it.
	hub.publishMemoChanged() // seq 3
	frame := string(mustReceive(t, client.events, time.Second))
	assert.Contains(t, frame, `"seq":3`)
}

func TestBuildSSEFrame(t *testing.T) {
	frame := buildSSEFrame(42, `data: {"type":"memo.changed"`)
	expected := "id: 42\ndata: {\"type\":\"memo.changed\",\"seq\":42}\n\n"
	assert.Equal(t, expected, string(frame))
}

func TestSSEFrameBackwardCompatibility(t *testing.T) {
	hub := NewSSEHub()
	client := hub.Subscribe()
	defer hub.Unsubscribe(client)

	hub.publishMemoChanged()
	frame := string(mustReceive(t, client.events, time.Second))

	// Old clients that only look for "data:" lines still find the type.
	assert.Contains(t, frame, `"type":"memo.changed"`)
	// The id: line is harmless for old clients.
	assert.Contains(t, frame, "id: 1\n")
}
