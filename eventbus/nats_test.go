package eventbus

import (
	"testing"
	"time"

	"github.com/kdwils/baldsky/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewNATSBus(t *testing.T) {
	t.Run("returns error when NATS connection fails", func(t *testing.T) {
		_, err := NewNATSBus(config.NATSConfig{
			URL:           "nats://invalid-host:9999",
			Subject:       "firehose.events",
			QueueGroup:    "baldsky-processors",
			ReconnectWait: 2 * time.Second,
		}, 5*time.Second, "baldsky-eventbus")

		require.Error(t, err)
		assert.Contains(t, err.Error(), "connect to NATS")
	})
}
