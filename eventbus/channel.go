package eventbus

import (
	"context"
	"sync"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
)

// ChannelBus is an in-process EventBus backed by a buffered Go channel. It
// has no external dependencies and works only when the publisher and
// subscriber run in the same process (single-binary mode).
type ChannelBus struct {
	ch     chan *comatproto.SyncSubscribeRepos_Commit
	closed chan struct{}
	once   sync.Once
}

// NewChannelBus returns a ChannelBus buffering up to bufferSize events.
func NewChannelBus(bufferSize int) *ChannelBus {
	return &ChannelBus{
		ch:     make(chan *comatproto.SyncSubscribeRepos_Commit, bufferSize),
		closed: make(chan struct{}),
	}
}

func (b *ChannelBus) Publish(ctx context.Context, evt *comatproto.SyncSubscribeRepos_Commit) error {
	select {
	case <-b.closed:
		return ErrClosed
	default:
	}

	select {
	case b.ch <- evt:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-b.closed:
		return ErrClosed
	}
}

func (b *ChannelBus) Subscribe(ctx context.Context, handler func(context.Context, *comatproto.SyncSubscribeRepos_Commit) error) error {
	for {
		select {
		case evt := <-b.ch:
			_ = handler(ctx, evt)
		case <-ctx.Done():
			return ctx.Err()
		case <-b.closed:
			return nil
		}
	}
}

func (b *ChannelBus) Close() error {
	b.once.Do(func() { close(b.closed) })
	return nil
}
