package aws

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
)

// Queue receives commands from an SQS FIFO queue (Config.QueueURL).
type Queue struct{ c *client }

// NewQueue is the queue of cfg, called over hc (nil: http.DefaultClient).
// It does no I/O.
func NewQueue(cfg Config, hc *http.Client) *Queue { return &Queue{newClient(cfg, hc)} }

// sqsBatch is the most messages SQS receives or deletes in one call.
const sqsBatch = 10

// Receive long-polls the queue for up to Config.Wait and returns up to
// ten messages, in their groups' order. Each delivery's attributes are
// its string message attributes, and its receipt its receipt handle. It
// fails with SQS's *Error, or the transport's error.
func (q *Queue) Receive(ctx context.Context) ([]bus.Delivery, error) {
	wait := min(cmp.Or(q.c.cfg.Wait, 20*time.Second), 20*time.Second)
	in := map[string]any{"QueueUrl": q.c.cfg.QueueURL, "MaxNumberOfMessages": sqsBatch, "WaitTimeSeconds": int(wait.Seconds()), "MessageAttributeNames": []string{"All"}}
	var out struct {
		Messages []struct {
			Body          string
			ReceiptHandle string
			Attributes    map[string]struct {
				StringValue string
			} `json:"MessageAttributes"`
		}
	}
	if err := q.sqs(ctx, wait, "ReceiveMessage", in, &out); err != nil {
		return nil, err
	}
	ds := make([]bus.Delivery, len(out.Messages))
	for i, m := range out.Messages {
		ds[i] = bus.Delivery{Body: []byte(m.Body), Receipt: m.ReceiptHandle, Attributes: map[string]string{}}
		for k, v := range m.Attributes {
			ds[i].Attributes[k] = v.StringValue
		}
	}
	return ds, nil
}

// Ack deletes ds from the queue, ten per call. It fails with SQS's
// *Error, naming the entries it could not delete, or the transport's
// error.
func (q *Queue) Ack(ctx context.Context, ds []bus.Delivery) error {
	for start := 0; start < len(ds); start += sqsBatch {
		var entries []map[string]string
		for i, d := range ds[start:min(start+sqsBatch, len(ds))] {
			entries = append(entries, map[string]string{"Id": strconv.Itoa(start + i), "ReceiptHandle": d.Receipt})
		}
		var out struct {
			Failed []failure
		}
		if err := q.sqs(ctx, 0, "DeleteMessageBatch", map[string]any{"QueueUrl": q.c.cfg.QueueURL, "Entries": entries}, &out); err != nil {
			return err
		}
		if err := batchError(out.Failed); err != nil {
			return err
		}
	}
	return nil
}

// sqs calls SQS's JSON API action with in, which waits up to wait, and
// decodes its answer into out.
func (q *Queue) sqs(ctx context.Context, wait time.Duration, action string, in, out any) error {
	body, _ := json.Marshal(in)
	answer, err := q.c.call(ctx, wait, "sqs", "application/x-amz-json-1.0", map[string]string{"X-Amz-Target": "AmazonSQS." + action}, body)
	if err != nil {
		return err
	}
	if err := json.Unmarshal(answer, out); err != nil {
		return fmt.Errorf("aws: sqs %s answered %q: %w", action, answer, err)
	}
	return nil
}
