// Package aws is the engine's bus adapter for AWS: commands from an SQS
// FIFO queue (Queue) and events on an SNS FIFO topic (Topic), over
// hand-written clients of their HTTP APIs signed with Signature Version
// 4. Credentials come from the standard sources a container has, in
// order: the environment, a web identity token (EKS IRSA), the container
// credentials endpoint (ECS, EKS Pod Identity), then the instance
// metadata service (IMDSv2).
package aws

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// Config is where the adapter reaches AWS. It is infrastructure
// configuration: it holds no secret.
type Config struct {
	// Region is the AWS region of the queue and the topic.
	Region string `json:"region"`
	// Endpoint, when set, is the base URL of every service the adapter
	// calls (a LocalStack or a VPC endpoint), else the service's own in
	// Region.
	Endpoint string `json:"endpoint,omitempty"`
	// QueueURL is the SQS FIFO queue of commands; producers send each
	// with the root of its session's tree as its MessageGroupId.
	QueueURL string `json:"queue_url,omitempty"`
	// TopicARN is the SNS FIFO topic of events.
	TopicARN string `json:"topic_arn,omitempty"`
	// Wait is how long a receive waits for messages, up to 20 seconds;
	// zero waits 20.
	Wait time.Duration `json:"wait,omitempty"`
	// Timeout bounds each call, beyond a receive's Wait; zero is 30
	// seconds.
	Timeout time.Duration `json:"timeout,omitempty"`
}

// Error is an error an AWS service answered.
type Error struct {
	Status  int
	Code    string
	Message string
}

func (e *Error) Error() string {
	return fmt.Sprintf("aws: %d %s: %s", e.Status, e.Code, e.Message)
}

// client calls the services of a Config with credentials of its own.
type client struct {
	cfg   Config
	hc    *http.Client
	creds *credentials
}

// newClient is a client of cfg over hc (nil: http.DefaultClient).
func newClient(cfg Config, hc *http.Client) *client {
	hc = cmp.Or(hc, http.DefaultClient)
	return &client{cfg: cfg, hc: hc, creds: &credentials{hc: hc, region: cfg.Region}}
}

// call posts body, of contentType, to service with the extra headers,
// signed, and returns the answer's body, within Config.Timeout beyond
// wait. It fails with an *Error for an answer that is not 200, and with
// the transport's or the credentials' error.
func (c *client) call(ctx context.Context, wait time.Duration, service, contentType string, headers map[string]string, body []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, wait+cmp.Or(c.cfg.Timeout, 30*time.Second))
	defer cancel()
	creds, err := c.creds.get(ctx)
	if err != nil {
		return nil, err
	}
	endpoint := cmp.Or(c.cfg.Endpoint, "https://"+service+"."+c.cfg.Region+".amazonaws.com")
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint+"/", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", contentType)
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	sign(req, body, creds, c.cfg.Region, service, time.Now())
	resp, err := c.hc.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, answerError(resp.StatusCode, out)
	}
	return out, nil
}

// answerError is the *Error of an answer of status with body: a JSON
// protocol's type and message, or a query protocol's XML code and
// message, else the body as the message.
func answerError(status int, body []byte) *Error {
	var j struct {
		Type    string `json:"__type"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &j) == nil {
		return &Error{Status: status, Code: j.Type[strings.LastIndexByte(j.Type, '#')+1:], Message: j.Message}
	}
	var x struct {
		Code    string `xml:"Error>Code"`
		Message string `xml:"Error>Message"`
	}
	if xml.Unmarshal(body, &x) == nil {
		return &Error{Status: status, Code: x.Code, Message: x.Message}
	}
	return &Error{Status: status, Message: string(body)}
}

// failure is an entry of a batch a service refused.
type failure struct {
	ID      string `json:"Id" xml:"Id"`
	Code    string
	Message string
}

// batchError is the *Error of the entries of a batch a service refused,
// which answered 200: none when it refused none.
func batchError(failed []failure) error {
	if len(failed) == 0 {
		return nil
	}
	texts := make([]string, len(failed))
	for i, f := range failed {
		texts[i] = f.ID + ": " + f.Code + " " + f.Message
	}
	return &Error{Status: http.StatusOK, Code: "BatchEntryFailed", Message: strings.Join(texts, "; ")}
}
