//go:build integration

package aws_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/exec"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus/aws"
)

// localstack is the LocalStack (SQS and SNS) the contract tests share, and
// its endpoint.
var localstack = sync.OnceValues(func() (testcontainers.Container, error) {
	return testcontainers.Run(context.Background(), "localstack/localstack:4.4",
		testcontainers.WithEnv(map[string]string{"SERVICES": "sqs,sns"}),
		testcontainers.WithExposedPorts("4566/tcp"),
		testcontainers.WithWaitStrategy(wait.ForLog("Ready.")),
	)
})

// awslocal runs the AWS CLI in LocalStack and decodes its JSON output
// into out, when set; it returns the container's endpoint.
func awslocal(t *testing.T, out any, args ...string) string {
	t.Helper()
	ctr, err := localstack()
	if err != nil {
		t.Fatalf("LocalStack: %v", err)
	}
	code, r, err := ctr.Exec(t.Context(), append([]string{"awslocal"}, args...), exec.Multiplexed())
	if err != nil {
		t.Fatal(err)
	}
	text, _ := io.ReadAll(r)
	if code != 0 {
		t.Fatalf("awslocal %v: %s", args, text)
	}
	if out != nil {
		if err := json.Unmarshal(text, out); err != nil {
			t.Fatalf("awslocal %v: %s", args, text)
		}
	}
	endpoint, err := ctr.PortEndpoint(t.Context(), "4566/tcp", "http")
	if err != nil {
		t.Fatal(err)
	}
	return endpoint
}

// fifoQueue creates a FIFO queue of this test alone and returns its URL,
// its ARN and the endpoint.
func fifoQueue(t *testing.T, name string) (string, string, string) {
	t.Helper()
	name += rand.Text() + ".fifo"
	var q struct{ QueueUrl string }
	endpoint := awslocal(t, &q, "sqs", "create-queue", "--queue-name", name, "--attributes", "FifoQueue=true,VisibilityTimeout=60")
	return q.QueueUrl, "arn:aws:sqs:us-east-1:000000000000:" + name, endpoint
}

// drain receives from q until it has n messages, acking each batch as
// it comes, when ack, as a FIFO queue holds a group's next message until
// the ones before it are deleted; it returns them.
func drain(t *testing.T, q *aws.Queue, n int, ack bool) []bus.Delivery {
	t.Helper()
	var got []bus.Delivery
	for len(got) < n {
		ds, err := q.Receive(t.Context())
		if err == nil && ack {
			err = q.Ack(t.Context(), ds)
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, ds...)
	}
	return got
}

// TestLocalStack_aTopicsMessagesArriveInTheirGroupsOrderOnceEach: messages
// published on an SNS FIFO topic reach a FIFO queue subscribed to it in
// each group's order, a message published again with its ID once.
func TestLocalStack_aTopicsMessagesArriveInTheirGroupsOrderOnceEach(t *testing.T) {
	// Arrange
	keys(t)
	var topic struct{ TopicArn string }
	awslocal(t, &topic, "sns", "create-topic", "--name", "events"+rand.Text()+".fifo", "--attributes", "FifoTopic=true")
	url, arn, endpoint := fifoQueue(t, "events")
	awslocal(t, nil, "sns", "subscribe", "--topic-arn", topic.TopicArn, "--protocol", "sqs",
		"--notification-endpoint", arn, "--attributes", "RawMessageDelivery=true")
	cfg := aws.Config{Region: "us-east-1", Endpoint: endpoint, TopicARN: topic.TopicArn, QueueURL: url, Wait: time.Second}
	var msgs []bus.Message
	for i := range 12 {
		key := []string{"a", "b"}[i%2]
		msgs = append(msgs, bus.Message{Key: key, ID: fmt.Sprint(key, i), Body: []byte(fmt.Sprint(key, i))})
	}

	// Act
	_, first := aws.NewTopic(cfg, nil).Publish(t.Context(), msgs)
	_, again := aws.NewTopic(cfg, nil).Publish(t.Context(), msgs[10:])
	err := errors.Join(first, again)
	got := drain(t, aws.NewQueue(cfg, nil), len(msgs), true)

	// Assert
	byKey := map[string][]string{}
	for _, d := range got {
		body := string(d.Body)
		byKey[body[:1]] = append(byKey[body[:1]], body)
	}
	if err != nil || len(got) != len(msgs) || !slices.Equal(byKey["a"], []string{"a0", "a2", "a4", "a6", "a8", "a10"}) || !slices.Equal(byKey["b"], []string{"b1", "b3", "b5", "b7", "b9", "b11"}) {
		t.Fatalf("publish %v; the queue had %v; want each group in order, once", err, byKey)
	}
}

// TestLocalStack_aQueuesCommandsArriveInOrderWithAttributesAndAnAckDeletesThem:
// commands sent to an SQS FIFO queue arrive in their group's order with
// their attributes, and once acked the queue holds none.
func TestLocalStack_aQueuesCommandsArriveInOrderWithAttributesAndAnAckDeletesThem(t *testing.T) {
	// Arrange
	keys(t)
	url, _, endpoint := fifoQueue(t, "commands")
	for i := range 3 {
		awslocal(t, nil, "sqs", "send-message", "--queue-url", url, "--message-group-id", "root", "--message-deduplication-id", fmt.Sprint("c", i),
			"--message-body", fmt.Sprint("command ", i), "--message-attributes", `{"subject":{"DataType":"String","StringValue":"svc"}}`)
	}
	q := aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: endpoint, QueueURL: url, Wait: time.Second}, nil)

	// Act
	got := drain(t, q, 3, false)
	ackErr := q.Ack(t.Context(), got)
	var attrs struct{ Attributes map[string]string }
	awslocal(t, &attrs, "sqs", "get-queue-attributes", "--queue-url", url, "--attribute-names", "ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible")

	// Assert
	var bodies []string
	for _, d := range got {
		bodies = append(bodies, string(d.Body)+" by "+d.Attributes["subject"])
	}
	if !slices.Equal(bodies, []string{"command 0 by svc", "command 1 by svc", "command 2 by svc"}) || ackErr != nil {
		t.Fatalf("received %v, ack %v; want the commands in order, by svc", bodies, ackErr)
	}
	if held := attrs.Attributes["ApproximateNumberOfMessages"] + "/" + attrs.Attributes["ApproximateNumberOfMessagesNotVisible"]; held != "0/0" {
		t.Fatalf("the queue holds %s messages after the ack; want 0/0", held)
	}
}
