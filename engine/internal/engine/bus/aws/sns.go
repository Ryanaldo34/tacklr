package aws

import (
	"context"
	"encoding/xml"
	"fmt"
	"net/http"
	"net/url"
	"strconv"

	"github.com/ryanaldo34/tacklr/engine/internal/engine/bus"
)

// Topic publishes events on an SNS FIFO topic (Config.TopicARN).
type Topic struct{ c *client }

// NewTopic is the topic of cfg, called over hc (nil: http.DefaultClient).
// It does no I/O.
func NewTopic(cfg Config, hc *http.Client) *Topic { return &Topic{newClient(cfg, hc)} }

// The limits of one PublishBatch: its entries, and the bytes of their
// messages.
const (
	snsBatch      = 10
	snsBatchBytes = 256 << 10
)

// Publish publishes msgs, in order, in batches of up to ten entries and
// 256 KiB: each with its Key as its MessageGroupId and its ID as its
// MessageDeduplicationId. It fails with SNS's *Error, naming the
// entries it refused, or the transport's error.
func (t *Topic) Publish(ctx context.Context, msgs []bus.Message) (int, error) {
	done := 0
	for done < len(msgs) {
		n, size := 0, 0
		rest := msgs[done:]
		for n < len(rest) && n < snsBatch && (n == 0 || size+len(rest[n].Body) <= snsBatchBytes) {
			size += len(rest[n].Body)
			n++
		}
		took, err := t.publishBatch(ctx, rest[:n])
		done += took
		if err != nil {
			return done, err
		}
	}
	return done, nil
}

// publishBatch publishes msgs in one PublishBatch, and returns how many
// of them from the first the topic took: all but those from the first it
// refused.
func (t *Topic) publishBatch(ctx context.Context, msgs []bus.Message) (int, error) {
	form := url.Values{"Action": {"PublishBatch"}, "Version": {"2010-03-31"}, "TopicArn": {t.c.cfg.TopicARN}}
	for i, m := range msgs {
		entry := "PublishBatchRequestEntries.member." + strconv.Itoa(i+1) + "."
		form.Set(entry+"Id", strconv.Itoa(i))
		form.Set(entry+"Message", string(m.Body))
		form.Set(entry+"MessageGroupId", m.Key)
		form.Set(entry+"MessageDeduplicationId", m.ID)
	}
	answer, err := t.c.call(ctx, 0, "sns", "application/x-www-form-urlencoded", nil, []byte(form.Encode()))
	if err != nil {
		return 0, err
	}
	var out struct {
		Failed []failure `xml:"PublishBatchResult>Failed>member"`
	}
	if err := xml.Unmarshal(answer, &out); err != nil {
		return 0, fmt.Errorf("aws: sns PublishBatch answered %q: %w", answer, err)
	}
	took := len(msgs)
	for _, f := range out.Failed {
		i, _ := strconv.Atoi(f.ID)
		took = min(took, i)
	}
	return took, batchError(out.Failed)
}
