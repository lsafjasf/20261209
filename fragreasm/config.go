package fragreasm

import (
	"fmt"
	"time"
)

const (
	// DefaultMaxMessageSize caps one logical message at 512 KiB.
	DefaultMaxMessageSize uint32 = 512 << 10
	// DefaultMaxFragmentSize caps one frame payload at 128 KiB.
	DefaultMaxFragmentSize uint32 = 128 << 10
	// DefaultMaxPendingBytes caps per-connection reassembly state at 768 KiB.
	DefaultMaxPendingBytes = 768 << 10
	// DefaultMaxPendingMessages caps the number of concurrent partial messages.
	DefaultMaxPendingMessages = 256
	// DefaultMaxFragmentsPerMessage bounds per-message fragment bookkeeping.
	DefaultMaxFragmentsPerMessage = 1024
	// DefaultFragmentTimeout is how long an untouched partial message lives.
	DefaultFragmentTimeout = 5 * time.Second
	// DefaultSweepInterval releases expired fragments within 20% of timeout.
	DefaultSweepInterval = DefaultFragmentTimeout / 5

	// HardMemoryLimit is the absolute per-connection reassembly budget.
	HardMemoryLimit = 1 << 20
)

// Config controls per-connection limits. Zero values are replaced by the
// defaults in New.
type Config struct {
	MaxMessageSize         uint32
	MaxFragmentSize        uint32
	MaxPendingBytes        int
	MaxPendingMessages     int
	MaxFragmentsPerMessage int
	FragmentTimeout        time.Duration
	SweepInterval          time.Duration
	Clock                  func() time.Time
}

// DefaultConfig returns the built-in limits, which keep all reassembly
// payload and bookkeeping below one megabyte per connection.
func DefaultConfig() Config {
	return Config{
		MaxMessageSize:         DefaultMaxMessageSize,
		MaxFragmentSize:        DefaultMaxFragmentSize,
		MaxPendingBytes:        DefaultMaxPendingBytes,
		MaxPendingMessages:     DefaultMaxPendingMessages,
		MaxFragmentsPerMessage: DefaultMaxFragmentsPerMessage,
		FragmentTimeout:        DefaultFragmentTimeout,
		SweepInterval:          DefaultSweepInterval,
		Clock:                  time.Now,
	}
}

func (c Config) normalized() (Config, error) {
	d := DefaultConfig()
	if c.MaxMessageSize == 0 {
		c.MaxMessageSize = d.MaxMessageSize
	}
	if c.MaxFragmentSize == 0 {
		c.MaxFragmentSize = d.MaxFragmentSize
	}
	if c.MaxPendingBytes == 0 {
		c.MaxPendingBytes = d.MaxPendingBytes
	}
	if c.MaxPendingMessages == 0 {
		c.MaxPendingMessages = d.MaxPendingMessages
	}
	if c.MaxFragmentsPerMessage == 0 {
		c.MaxFragmentsPerMessage = d.MaxFragmentsPerMessage
	}
	if c.FragmentTimeout == 0 {
		c.FragmentTimeout = d.FragmentTimeout
	}
	if c.SweepInterval == 0 {
		c.SweepInterval = d.SweepInterval
	}
	if c.Clock == nil {
		c.Clock = time.Now
	}
	if c.MaxPendingBytes > HardMemoryLimit {
		return Config{}, fmt.Errorf("fragreasm: MaxPendingBytes %d exceeds hard limit %d",
			c.MaxPendingBytes, HardMemoryLimit)
	}
	if c.MaxMessageSize < 1 || c.MaxFragmentSize < 1 {
		return Config{}, fmt.Errorf("fragreasm: message and fragment limits must be positive")
	}
	if c.MaxFragmentSize > c.MaxMessageSize {
		return Config{}, fmt.Errorf("fragreasm: MaxFragmentSize exceeds MaxMessageSize")
	}
	worstCase := int64(c.MaxMessageSize) + messageOverheadBytes +
		int64(c.MaxFragmentsPerMessage)*spanBytes
	if worstCase > int64(c.MaxPendingBytes) {
		return Config{}, fmt.Errorf("fragreasm: one maximum message cannot fit in the pending budget")
	}
	if c.MaxPendingMessages < 1 || c.MaxFragmentsPerMessage < 1 {
		return Config{}, fmt.Errorf("fragreasm: message and fragment counts must be positive")
	}
	if c.FragmentTimeout <= 0 || c.SweepInterval <= 0 {
		return Config{}, fmt.Errorf("fragreasm: timeout and sweep interval must be positive")
	}
	if c.SweepInterval > c.FragmentTimeout/5 {
		return Config{}, fmt.Errorf("fragreasm: SweepInterval must not exceed 20%% of FragmentTimeout")
	}
	return c, nil
}

// Stats is a snapshot of one connection's counters and current footprint.
// PendingBytes includes payload buffers plus bounded bookkeeping; it never
// exceeds Config.MaxPendingBytes.
type Stats struct {
	Messages              uint64
	PayloadBytes          uint64
	Frames                uint64
	InputBytes            uint64
	RejectedFragments     uint64
	ParseErrors           uint64
	DroppedMessages       uint64
	DroppedPayloadBytes   uint64
	TimedOutMessages      uint64
	OverflowDropped       uint64
	CloseDropped          uint64
	PendingMessages       int
	PendingBytes          int
	PendingPayloadBytes   int
	HighWaterPendingBytes int
	HighWaterPendingMsgs  int
	Closed                bool
	Broken                bool
}
