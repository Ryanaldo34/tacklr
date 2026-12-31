// Package bus is the boundary between the engine and a vendor's messaging:
// the event bus the engine publishes its sessions' logged events and its
// command rejections on (Publisher), and the queue it takes host API
// commands from (Queue). Each vendor's adapter is its own package, linked
// only into a binary that imports it.
//
// Delivery is at least once both ways: a consumer of the bus dedupes by
// session and seq (session.Published), and the engine takes a redelivered
// command once by the state it names (session.Prompt.Number).
package bus

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// MaxBody is the largest message body the engine publishes: the smallest
// limit of the vendors it has adapters for (SNS, Service Bus standard).
// An event whose message would be larger goes without it
// (session.Published.Omitted).
const MaxBody = 250 << 10

// Message is one message to publish.
type Message struct {
	// Key orders the bus's messages: messages of one key arrive in the
	// order they were published. It is the Token of the root of the
	// session's tree.
	Key string
	// ID names the message for the vendor's dedupe of a message published
	// again: the Token of its session and seq, or of the queue delivery
	// it rejects.
	ID   string
	Body []byte
}

// Publisher publishes messages on a vendor's event bus.
type Publisher interface {
	// Publish publishes msgs, in order, and returns once the bus has
	// every one of them. It returns n, how many of msgs from the first the
	// bus has, and fails when it cannot tell that the bus has the rest:
	// the caller publishes again from msgs[n], and the bus dedupes the
	// ones it has by ID where it can.
	Publish(ctx context.Context, msgs []Message) (n int, err error)
}

// Delivery is one message a Queue received: its body, its attributes and
// the vendor's handle of it, which Ack takes.
type Delivery struct {
	Body       []byte
	Attributes map[string]string
	Receipt    string
}

// Queue is a vendor's queue of commands.
type Queue interface {
	// Receive waits for messages, and returns the ones the queue has, at
	// most a vendor's batch, in the queue's order: none when its wait ends
	// with none. A message it returned that is not acked is delivered
	// again later.
	Receive(ctx context.Context) ([]Delivery, error)
	// Ack removes ds from the queue.
	Ack(ctx context.Context, ds []Delivery) error
}

// Token is parts as a key or an ID every vendor takes: the hex SHA-256 of
// parts joined by NUL, 64 characters of [0-9a-f].
func Token(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:])
}
