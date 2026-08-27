package eventbus

import (
	"bytes"
	"context"
	"fmt"
	"time"

	comatproto "github.com/bluesky-social/indigo/api/atproto"
	"github.com/nats-io/nats.go"

	"github.com/kdwils/baldsky/config"
)

// NATSBus is a distributed EventBus backed by NATS. Events are serialized to
// CBOR on publish and deserialized on delivery. Subscribers in the same
// queue group compete for events, allowing the processor tier to scale
// horizontally.
type NATSBus struct {
	nc           *nats.Conn
	subject      string
	queueGroup   string
	flushTimeout time.Duration
}

// NewNATSBus connects to NATS using natsCfg and returns a NATSBus. name is
// used as the NATS connection name for observability.
func NewNATSBus(natsCfg config.NATSConfig, flushTimeout time.Duration, name string) (*NATSBus, error) {
	nc, err := nats.Connect(natsCfg.URL,
		nats.Name(name),
		nats.MaxReconnects(-1),
		nats.ReconnectWait(natsCfg.ReconnectWait),
	)
	if err != nil {
		return nil, fmt.Errorf("connect to NATS: %w", err)
	}
	return &NATSBus{
		nc:           nc,
		subject:      natsCfg.Subject,
		queueGroup:   natsCfg.QueueGroup,
		flushTimeout: flushTimeout,
	}, nil
}

func (b *NATSBus) Publish(ctx context.Context, evt *comatproto.SyncSubscribeRepos_Commit) error {
	var buf bytes.Buffer
	if err := evt.MarshalCBOR(&buf); err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}

	if err := b.nc.Publish(b.subject, buf.Bytes()); err != nil {
		return fmt.Errorf("publish: %w", err)
	}

	if b.flushTimeout > 0 {
		if err := b.nc.FlushTimeout(b.flushTimeout); err != nil {
			return fmt.Errorf("flush: %w", err)
		}
	}

	return nil
}

func (b *NATSBus) Subscribe(ctx context.Context, handler func(context.Context, *comatproto.SyncSubscribeRepos_Commit) error) error {
	deliver := func(msg *nats.Msg) {
		var evt comatproto.SyncSubscribeRepos_Commit
		if err := evt.UnmarshalCBOR(bytes.NewReader(msg.Data)); err != nil {
			return
		}
		_ = handler(ctx, &evt)
	}

	var sub *nats.Subscription
	var err error
	if b.queueGroup != "" {
		sub, err = b.nc.QueueSubscribe(b.subject, b.queueGroup, deliver)
	} else {
		sub, err = b.nc.Subscribe(b.subject, deliver)
	}
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}

	<-ctx.Done()
	if err := sub.Drain(); err != nil {
		return fmt.Errorf("drain subscription: %w", err)
	}
	return ctx.Err()
}

func (b *NATSBus) Close() error {
	b.nc.Close()
	return nil
}
