package nats

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/tlstest"
)

// op is one protocol operation a client sent: its name, its arguments
// and its payload.
type op struct {
	name    string
	args    []string
	payload string
}

// scripted is a NATS server on a local port for one test: it greets each
// connection with info, takes its CONNECT and PING, and then answers each
// operation with what answer returns for it, written as is; a PING it is
// not asked about gets a PONG. With tlsConfig it upgrades the connection
// after its INFO. It returns its URL, and how many connections it took.
func scripted(t *testing.T, info string, tlsConfig *tls.Config, answer func(conn int, o op) string) (string, *atomic.Int32) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var conns atomic.Int32
	var wg sync.WaitGroup
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
	})
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			n := int(conns.Add(1))
			wg.Go(func() {
				defer nc.Close()
				context.AfterFunc(t.Context(), func() { _ = nc.Close() })
				fmt.Fprintf(nc, "INFO %s\r\n", info)
				if tlsConfig != nil {
					s := tls.Server(nc, tlsConfig)
					if s.Handshake() != nil {
						return
					}
					nc = s
				}
				serve(nc, func(o op) string { return answer(n, o) })
			})
		}
	}()
	return "nats://" + ln.Addr().String(), &conns
}

// hangUp ends an answer after which the server closes the connection.
const hangUp = "\x04"

// serve reads nc's operations and writes what answer returns for each.
func serve(nc net.Conn, answer func(op) string) {
	r := bufio.NewReader(nc)
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		o := op{name: fields[0], args: fields[1:]}
		if o.name == "PUB" || o.name == "HPUB" {
			size, _ := strconv.Atoi(o.args[len(o.args)-1])
			buf := make([]byte, size+2)
			if _, err := io.ReadFull(r, buf); err != nil {
				return
			}
			o.payload = string(buf[:size])
		}
		out := answer(o)
		if out == "" && o.name == "PING" {
			out = "PONG\r\n"
		}
		out, closing := strings.CutSuffix(out, hangUp)
		if _, err := io.WriteString(nc, out); err != nil || closing {
			return
		}
	}
}

// status is a header-only message to the inbox of o, the operation
// after its subscription, with status.
func status(sid string, o op, status string) string {
	header := "NATS/1.0 " + status + "\r\n\r\n"
	return fmt.Sprintf("HMSG %s %s %d %d\r\n%s\r\n", o.args[1], sid, len(header), len(header), header)
}

// TestTopic_failsWithWhatJetStreamAnswered: a publish no stream takes, one
// the stream refuses, one whose ack does not read and one whose server
// hangs up each fail naming why; a publish to a server that does not
// answer ends with its context, and the next one dials again.
func TestTopic_failsWithWhatJetStreamAnswered(t *testing.T) {
	t.Parallel()
	// Arrange
	var sid string
	var publishes atomic.Int32
	unanswered, stop := context.WithCancel(t.Context())
	url, conns := scripted(t, `{}`, nil, func(conn int, o op) string {
		switch {
		case o.name == "SUB":
			sid = o.args[1]
		case o.name == "HPUB" && conn == 2:
			stop()
		case o.name == "HPUB" && conn == 1:
			switch publishes.Add(1) {
			case 1:
				return status(sid, o, "503")
			case 2:
				body := `{"error":{"code":503,"err_code":10077,"description":"maximum messages exceeded"}}`
				return fmt.Sprintf("MSG %s %s %d\r\n%s\r\n", o.args[1], sid, len(body), body)
			case 3:
				return fmt.Sprintf("MSG %s %s 3\r\nnot\r\n", o.args[1], sid)
			case 4:
				return hangUp
			}
		case o.name == "HPUB" && conn == 3:
			return fmt.Sprintf("MSG %s %s 2\r\n{}\r\n", o.args[1], sid)
		}
		return ""
	})
	topic := NewTopic(Config{URL: url, Subject: "events"})
	one := []bus.Message{{Key: "k", ID: "i", Body: []byte("b")}}

	// Act
	var errs []error
	for range 4 {
		_, err := topic.Publish(t.Context(), one)
		errs = append(errs, err)
	}
	_, err := topic.Publish(unanswered, one)
	errs = append(errs, err)
	_, again := topic.Publish(t.Context(), one)

	// Assert
	for i, want := range []string{"answered 503", "maximum messages exceeded", "a publish ack", "EOF", "context canceled"} {
		if errs[i] == nil || !strings.Contains(errs[i].Error(), want) {
			t.Errorf("publish %d: %v; want an error naming %q", i+1, errs[i], want)
		}
	}
	if again != nil || conns.Load() != 3 {
		t.Fatalf("the publish after the timeout %v on %d connections; want it acked on a third", again, conns.Load())
	}
}

// TestTopic_countsTheMessagesTheStreamAcknowledgedBeforeTheFirstItRefused:
// a publish whose second message the stream refuses returns that it took
// one, and the refusal.
func TestTopic_countsTheMessagesTheStreamAcknowledgedBeforeTheFirstItRefused(t *testing.T) {
	t.Parallel()
	// Arrange
	var sid string
	var publishes atomic.Int32
	url, _ := scripted(t, `{}`, nil, func(_ int, o op) string {
		switch {
		case o.name == "SUB":
			sid = o.args[1]
		case o.name == "HPUB" && publishes.Add(1) == 1:
			return fmt.Sprintf("MSG %s %s 2\r\n{}\r\n", o.args[1], sid)
		case o.name == "HPUB":
			return status(sid, o, "503")
		}
		return ""
	})
	topic := NewTopic(Config{URL: url, Subject: "events"})
	msgs := []bus.Message{{Key: "k", ID: "a", Body: []byte("a")}, {Key: "k", ID: "b", Body: []byte("b")}, {Key: "k", ID: "c", Body: []byte("c")}}

	// Act
	n, err := topic.Publish(t.Context(), msgs)

	// Assert
	if n != 1 || err == nil || !strings.Contains(err.Error(), "503") {
		t.Fatalf("publish took %d, %v; want 1, then the refusal", n, err)
	}
}

// TestQueue_receivesWhatTheConsumerHasThenWaitsForOne: a receive returns
// the messages a no-wait pull delivers, with their headers and ack
// subjects; with none it waits for one; a status other than no messages
// or a timeout fails it; an ack waits for the consumer to confirm it, and
// fails with the status it answers.
func TestQueue_receivesWhatTheConsumerHasThenWaitsForOne(t *testing.T) {
	t.Parallel()
	// Arrange
	var sid string
	var pulls, acks atomic.Int32
	url, _ := scripted(t, `{}`, nil, func(_ int, o op) string {
		switch {
		case o.name == "SUB":
			sid = o.args[1]
		case o.name == "PUB" && strings.HasPrefix(o.args[0], "$JS.API.CONSUMER.MSG.NEXT.CMDS.engine"):
			switch pulls.Add(1) {
			case 1:
				header := "NATS/1.0\r\nsubject: svc\r\n\r\n"
				return fmt.Sprintf("HMSG cmds.root %s $JS.ACK.1 %d %d\r\n%sone\r\nMSG cmds.root %s $JS.ACK.2 3\r\ntwo\r\n", sid, len(header), len(header)+3, header, sid) + status(sid, o, "408 Request Timeout")
			case 2:
				return status(sid, o, "404 No Messages")
			case 3:
				return fmt.Sprintf("MSG cmds.root %s $JS.ACK.3 5\r\nthree\r\n", sid)
			default:
				return status(sid, o, "409 Consumer Deleted")
			}
		case o.name == "PUB" && strings.HasPrefix(o.args[0], "$JS.ACK."):
			if acks.Add(1) > 2 {
				return status(sid, o, "404 Not Found")
			}
			return fmt.Sprintf("MSG %s %s 0\r\n\r\n", o.args[1], sid)
		}
		return ""
	})
	q := NewQueue(Config{URL: url, Stream: "CMDS", Consumer: "engine", Batch: 3, Wait: time.Second})

	// Act
	first, firstErr := q.Receive(t.Context())
	ackErr := q.Ack(t.Context(), first)
	waited, waitedErr := q.Receive(t.Context())
	gone := q.Ack(t.Context(), waited)
	_, deleted := q.Receive(t.Context())

	// Assert
	if firstErr != nil || len(first) != 2 || string(first[0].Body) != "one" || first[0].Attributes["subject"] != "svc" || first[1].Receipt != "$JS.ACK.2" {
		t.Fatalf("received %+v %v; want one, with its header, and two", first, firstErr)
	}
	if ackErr != nil || gone == nil || !strings.Contains(gone.Error(), "404 Not Found") {
		t.Fatalf("acks %v, then %v; want both confirmed, then the consumer's status", ackErr, gone)
	}
	if waitedErr != nil || len(waited) != 1 || string(waited[0].Body) != "three" {
		t.Fatalf("the waiting receive %+v %v; want three", waited, waitedErr)
	}
	if deleted == nil || !strings.Contains(deleted.Error(), "409 Consumer Deleted") {
		t.Fatalf("a receive of a deleted consumer %v; want its status", deleted)
	}
}

// TestQueue_aServerThatDoesNotAnswerIsDialedAgain: a receive the server
// does not answer, which ends with its context, or one the server hangs
// up on, fails and the next receive dials again; its pulls end with no
// messages; an ack the server does not confirm ends with its context.
func TestQueue_aServerThatDoesNotAnswerIsDialedAgain(t *testing.T) {
	t.Parallel()
	// Arrange
	var mu sync.Mutex
	var sid string
	unanswered, stop := context.WithCancel(t.Context())
	unconfirmed, stopAck := context.WithCancel(t.Context())
	url, conns := scripted(t, `{}`, nil, func(conn int, o op) string {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case o.name == "SUB":
			sid = o.args[1]
		case o.name == "PUB" && strings.HasPrefix(o.args[0], "$JS.ACK."):
			stopAck()
		case o.name == "PUB" && conn == 1:
			stop()
		case o.name == "PUB" && conn == 2:
			return hangUp
		case o.name == "PUB" && conn == 3:
			return status(sid, o, "408 Request Timeout")
		}
		return ""
	})
	q := NewQueue(Config{URL: url, Stream: "S", Consumer: "C", Wait: time.Millisecond})

	// Act
	_, ended := q.Receive(unanswered)
	_, hungUp := q.Receive(t.Context())
	got, err := q.Receive(t.Context())
	ackErr := q.Ack(unconfirmed, []bus.Delivery{{Receipt: "$JS.ACK.1"}})

	// Assert
	if !errors.Is(ended, context.Canceled) || !errors.Is(hungUp, io.EOF) || err != nil || len(got) != 0 || conns.Load() != 3 {
		t.Fatalf("receives %v, %v, then %+v %v on %d connections; want its context's end, EOF, then none on a third connection", ended, hungUp, got, err, conns.Load())
	}
	if !errors.Is(ackErr, context.Canceled) {
		t.Fatalf("an ack the server does not confirm %v; want its context's end", ackErr)
	}
}

// TestDial_connectsOverTLSWithItsCredentials: a server that requires TLS
// gets it, verified with the configured roots, and the user and password
// in CONNECT.
func TestDial_connectsOverTLSWithItsCredentials(t *testing.T) {
	t.Parallel()
	// Arrange
	ca := tlstest.NewAuthority(t)
	connects := make(chan string, 1)
	url, _ := scripted(t, `{"tls_required":true}`, ca.ServerConfig(t), func(_ int, o op) string {
		if o.name == "CONNECT" {
			connects <- strings.Join(o.args, " ")
		}
		return ""
	})
	q := NewQueue(Config{URL: url, User: "engine", Password: "pw", TLS: tlstest.ClientConfig(t, ca, ca)})

	// Act
	err := q.Ack(t.Context(), nil)
	closeErr := q.Close()

	// Assert
	if connect := <-connects; err != nil || closeErr != nil || !strings.Contains(connect, `"user":"engine"`) || !strings.Contains(connect, `"tls_required":true`) {
		t.Fatalf("ack %v, close %v, connect %s; want a TLS connection as engine", err, closeErr, connect)
	}
}

// TestDial_failsWithWhatWentWrong: a URL that does not parse, a server
// that is not there, one that does not open with INFO, one that refuses
// the connection and one that hangs up each fail the call naming why;
// TLS a server does not speak times out.
func TestDial_failsWithWhatWentWrong(t *testing.T) {
	t.Parallel()
	// Arrange
	plain := func(info string, answer func(int, op) string) string {
		url, _ := scripted(t, info, nil, answer)
		return url
	}
	none := func(int, op) string { return "" }
	refused := plain(`{}`, func(_ int, o op) string {
		if o.name == "CONNECT" {
			return "-ERR 'Authorization Violation'\r\n"
		}
		return ""
	})
	hangsUp := plain(`{}`, func(_ int, o op) string {
		if o.name == "CONNECT" {
			return "+OK\r\n" + hangUp
		}
		return ""
	})
	tlsURL := strings.Replace(plain(`{}`, none), "nats://", "tls://", 1)
	cases := map[string]string{
		"%":                     "invalid URL escape",
		"nats://127.0.0.1:0":    "connection refused",
		plain(`not json`, none): "not INFO",
		refused:                 "Authorization Violation",
		tlsURL:                  "deadline exceeded",
	}
	cases[hangsUp] = "EOF"

	for url, want := range cases {
		// Act
		cfg := Config{URL: url, Wait: time.Millisecond}
		if url == tlsURL {
			cfg.Timeout = 100 * time.Millisecond
		}
		_, err := NewQueue(cfg).Receive(t.Context())
		_, pubErr := NewTopic(cfg).Publish(t.Context(), nil)
		errs := []error{err, NewQueue(cfg).Ack(t.Context(), nil), pubErr}
		closeErr := NewQueue(cfg).Close()

		// Assert
		for _, err := range errs {
			if err == nil || !strings.Contains(err.Error(), want) || closeErr != nil {
				t.Errorf("%s: %v (close %v); want an error naming %q", url, err, closeErr, want)
			}
		}
	}
}

// TestConn_answersPingsAndEndsOnTheServersError: the client answers the
// server's PING, and a server's -ERR, or a message line it cannot read,
// ends the connection, failing the call that waits on it.
func TestConn_answersPingsAndEndsOnTheServersError(t *testing.T) {
	t.Parallel()
	// Arrange
	pinged, stop := context.WithCancel(t.Context())
	ending := []string{"-ERR 'Unknown Protocol Operation'\r\n", "MSG a 1\r\n", "MSG a 1 x\r\n", "HMSG a 1 9 3\r\n", "MSG a 1 9\r\nshort"}
	url, _ := scripted(t, `{}`, nil, func(conn int, o op) string {
		switch o.name {
		case "PONG":
			stop()
		case "HPUB":
			return "PING\r\n"
		case "PUB":
			return ending[conn-2] + hangUp
		}
		return ""
	})
	q := NewQueue(Config{URL: url})
	topic := NewTopic(Config{URL: url})

	// Act
	_, _ = topic.Publish(pinged, []bus.Message{{Key: "k", ID: "i"}})
	var errs []error
	for range ending {
		errs = append(errs, q.Ack(t.Context(), []bus.Delivery{{Receipt: "$JS.ACK.1"}}))
	}

	// Assert
	for i, want := range []string{"Unknown Protocol Operation", "message line with 2 fields", "sizes [x]", "sizes [9 3]", "EOF"} {
		if errs[i] == nil || !strings.Contains(errs[i].Error(), want) {
			t.Errorf("after %q: %v; want the connection's end naming %q", ending[i], errs[i], want)
		}
	}
}
