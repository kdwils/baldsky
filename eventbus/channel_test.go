package eventbus

import (
	"context"
	"sync"
	"testing"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChannelBusPublishSubscribe(t *testing.T) {
	t.Run("subscriber receives published event", func(t *testing.T) {
		bus := NewChannelBus(1)
		ctx := t.Context()

		received := make(chan *comatproto.SyncSubscribeRepos_Commit, 1)
		go func() {
			_ = bus.Subscribe(ctx, func(_ context.Context, evt *comatproto.SyncSubscribeRepos_Commit) error {
				received <- evt
				return nil
			})
		}()

		evt := &comatproto.SyncSubscribeRepos_Commit{Repo: "did:plc:test", Seq: 1}
		require.NoError(t, bus.Publish(ctx, evt))

		select {
		case got := <-received:
			assert.Equal(t, evt, got)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for event")
		}
	})

	t.Run("handler error does not stop subscription", func(t *testing.T) {
		bus := NewChannelBus(2)
		ctx := t.Context()

		var mu sync.Mutex
		var seqs []int64
		done := make(chan struct{})
		go func() {
			_ = bus.Subscribe(ctx, func(_ context.Context, evt *comatproto.SyncSubscribeRepos_Commit) error {
				mu.Lock()
				seqs = append(seqs, evt.Seq)
				mu.Unlock()
				if len(seqs) == 2 {
					close(done)
				}
				return assert.AnError
			})
		}()

		require.NoError(t, bus.Publish(ctx, &comatproto.SyncSubscribeRepos_Commit{Seq: 1}))
		require.NoError(t, bus.Publish(ctx, &comatproto.SyncSubscribeRepos_Commit{Seq: 2}))

		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for both events")
		}

		mu.Lock()
		defer mu.Unlock()
		assert.Equal(t, []int64{1, 2}, seqs)
	})

	t.Run("publish blocks then returns ctx error when cancelled", func(t *testing.T) {
		bus := NewChannelBus(1)
		ctx, cancel := context.WithCancel(context.Background())

		require.NoError(t, bus.Publish(context.Background(), &comatproto.SyncSubscribeRepos_Commit{Seq: 1}))

		errCh := make(chan error, 1)
		go func() {
			errCh <- bus.Publish(ctx, &comatproto.SyncSubscribeRepos_Commit{Seq: 2})
		}()

		cancel()

		select {
		case err := <-errCh:
			assert.ErrorIs(t, err, context.Canceled)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for publish to unblock")
		}
	})

	t.Run("subscribe returns nil when bus is closed", func(t *testing.T) {
		bus := NewChannelBus(1)
		errCh := make(chan error, 1)
		go func() {
			errCh <- bus.Subscribe(context.Background(), func(context.Context, *comatproto.SyncSubscribeRepos_Commit) error {
				return nil
			})
		}()

		require.NoError(t, bus.Close())
		require.NoError(t, bus.Close()) // safe to call twice

		select {
		case err := <-errCh:
			assert.NoError(t, err)
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for subscribe to return")
		}
	})

	t.Run("publish after close returns ErrClosed", func(t *testing.T) {
		bus := NewChannelBus(1)
		require.NoError(t, bus.Close())

		err := bus.Publish(context.Background(), &comatproto.SyncSubscribeRepos_Commit{Seq: 1})
		assert.ErrorIs(t, err, ErrClosed)
	})
}
