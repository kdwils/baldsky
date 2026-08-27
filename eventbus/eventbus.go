// Package eventbus abstracts how raw firehose commit frames move between the
// ingester and processor tiers. ChannelBus is the zero-dependency default for
// single-binary deployments; NATSBus is the opt-in transport for distributed
// deployments that need to scale the processor tier independently.
package eventbus

import (
	"context"
	"errors"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
)

// ErrClosed is returned by Publish and Subscribe once the bus has been closed.
var ErrClosed = errors.New("eventbus: closed")

// EventBus moves firehose commit events from an ingester to one or more
// processors.
type EventBus interface {
	// Publish sends evt to the bus. It blocks until the event is accepted,
	// ctx is cancelled, or the bus is closed.
	Publish(ctx context.Context, evt *comatproto.SyncSubscribeRepos_Commit) error

	// Subscribe registers handler to receive events and blocks until ctx is
	// cancelled or the bus is closed. A non-nil handler error is not fatal to
	// the subscription; the bus continues delivering subsequent events.
	Subscribe(ctx context.Context, handler func(context.Context, *comatproto.SyncSubscribeRepos_Commit) error) error

	// Close releases resources held by the bus. It is safe to call more than
	// once.
	Close() error
}
