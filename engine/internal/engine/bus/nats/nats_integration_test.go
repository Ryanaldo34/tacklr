//go:build integration

package nats

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
)

// server is the NATS server with JetStream the contract tests share, by
// its URL.
var server = sync.OnceValues(func() (string, error) {
	ctx := context.Background()
	ctr, err := testcontainers.Run(ctx, "nats:2.12-alpine",
		testcontainers.WithCmd("-js"),
		testcontainers.WithExposedPorts("4222/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("Server is ready")),
	)
	if err != nil {
		return "", err
	}
	return ctr.PortEndpoint(ctx, "4222/tcp", "nats")
})

// jetstream makes a stream of the subjects under prefix, in memory, and
// its durable pull consumer with explicit acks, through the JetStream
// API, both named for this test alone; it returns the server's URL, the
// name and the prefix.
func jetstream(t *testing.T, prefix string) (string, string, string) {
	t.Helper()
	name := strings.ToUpper(prefix) + rand.Text()
	prefix += "." + name
	url, err := server()
	if err != nil {
		t.Fatalf("NATS: %v", err)
	}
	c, err := dial(t.Context(), Config{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.nc.Close() })
	api(t, c, "$JS.API.STREAM.CREATE."+name, map[string]any{"name": name, "subjects": []string{prefix + ".>"}, "storage": "memory", "duplicate_window": time.Minute})
	api(t, c, "$JS.API.CONSUMER.CREATE."+name+"."+name, map[string]any{"stream_name": name, "config": map[string]any{"durable_name": name, "ack_policy": "explicit", "ack_wait": time.Minute}})
	return url, name, prefix
}

// api sends req, nil for none, to the JetStream API subject and fails t
// on an error answer; it returns the answer.
func api(t *testing.T, c *conn, subject string, req any) map[string]any {
	t.Helper()
	var body []byte
	if req != nil {
		body, _ = json.Marshal(req)
	}
	sub, reply, in, end := c.request(1)
	defer end()
	c.write(t.Context(), sub, fmt.Sprintf("PUB %s %s %d\r\n%s\r\n", subject, reply, len(body), body))
	var out map[string]any
	if err := json.Unmarshal((<-in).data, &out); err != nil || out["error"] != nil {
		t.Fatalf("%s: %v %v", subject, out, err)
	}
	return out
}

// drain receives from q until it has n messages, acking each batch, and
// returns them.
func drain(t *testing.T, q *Queue, n int) []bus.Delivery {
	t.Helper()
	var got []bus.Delivery
	for len(got) < n {
		ds, err := q.Receive(t.Context())
		if err == nil {
			err = q.Ack(t.Context(), ds)
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ds...)
	}
	return got
}

// TestJetStream_publishedMessagesArriveInOrderOnceEach: messages a topic
// publishes, some of them again, are in the stream once each, in the
// order published, under the subject of their key.
func TestJetStream_publishedMessagesArriveInOrderOnceEach(t *testing.T) {
	t.Parallel()
	// Arrange
	url, name, prefix := jetstream(t, "events")
	topic := NewTopic(Config{URL: url, Subject: prefix})
	t.Cleanup(func() { _ = topic.Close() })
	var msgs []bus.Message
	for i := range 12 {
		msgs = append(msgs, bus.Message{Key: []string{"a", "b"}[i%2], ID: fmt.Sprint("m", i), Body: fmt.Append(nil, "m", i)})
	}
	q := NewQueue(Config{URL: url, Stream: name, Consumer: name, Wait: time.Second})
	t.Cleanup(func() { _ = q.Close() })

	// Act
	_, err := topic.Publish(t.Context(), msgs)
	_, again := topic.Publish(t.Context(), msgs[10:])
	got := drain(t, q, len(msgs))

	// Assert
	var bodies, ids []string
	for _, d := range got {
		bodies, ids = append(bodies, string(d.Body)), append(ids, d.Attributes["Nats-Msg-Id"])
	}
	if err != nil || again != nil || !slices.Equal(bodies, ids) || len(bodies) != len(msgs) || bodies[11] != "m11" {
		t.Fatalf("publish %v, again %v; the stream had %v with ids %v, want m0 to m11 once each", err, again, bodies, ids)
	}
}

// TestJetStream_aConsumersCommandsArriveInOrderWithHeadersAndAnAckRemovesThem:
// commands in a stream arrive in order with their headers, and once acked
// the consumer has none pending.
func TestJetStream_aConsumersCommandsArriveInOrderWithHeadersAndAnAckRemovesThem(t *testing.T) {
	t.Parallel()
	// Arrange
	url, name, prefix := jetstream(t, "commands")
	c, err := dial(t.Context(), Config{URL: url})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.nc.Close() })
	for i := range 3 {
		header, body := "NATS/1.0\r\nsubject: svc\r\n\r\n", fmt.Sprint("command ", i)
		c.write(t.Context(), fmt.Sprintf("HPUB %s.root %d %d\r\n%s%s\r\n", prefix, len(header), len(header)+len(body), header, body))
	}
	q := NewQueue(Config{URL: url, Stream: name, Consumer: name, Batch: 5, Wait: time.Second})
	t.Cleanup(func() { _ = q.Close() })

	// Act
	got := drain(t, q, 3)
	info := api(t, c, "$JS.API.CONSUMER.INFO."+name+"."+name, nil)

	// Assert
	var bodies []string
	for _, d := range got {
		bodies = append(bodies, string(d.Body)+" by "+d.Attributes["subject"])
	}
	if !slices.Equal(bodies, []string{"command 0 by svc", "command 1 by svc", "command 2 by svc"}) {
		t.Fatalf("received %v; want the commands in order, by svc", bodies)
	}
	if info["num_ack_pending"] != 0.0 || info["num_pending"] != 0.0 {
		t.Fatalf("the consumer has %v pending acks and %v pending messages; want none", info["num_ack_pending"], info["num_pending"])
	}
}
