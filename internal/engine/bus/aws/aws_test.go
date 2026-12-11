package aws_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/internal/engine/bus"
	"github.com/ryanaldo34/tacklr/internal/engine/bus/aws"
)

// request is a request a fake AWS service took: its target or action, its
// body, and its headers.
type request struct {
	target string
	body   string
	header http.Header
}

// service is an AWS endpoint that answers each request with the next of
// answers (status and body), and records what it took.
func service(t *testing.T, answers ...string) (string, func() []request) {
	t.Helper()
	var mu sync.Mutex
	var took []request
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		target := r.Header.Get("X-Amz-Target")
		if form, err := url.ParseQuery(string(body)); err == nil && form.Get("Action") != "" {
			target = form.Get("Action")
		}
		took = append(took, request{target: target, body: string(body), header: r.Header.Clone()})
		answer := answers[min(len(took), len(answers))-1]
		status := http.StatusOK
		if code, rest, ok := strings.Cut(answer, " "); ok && len(code) == 3 {
			_, _ = fmt.Sscan(code, &status)
			answer = rest
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, answer)
	}))
	t.Cleanup(srv.Close)
	return srv.URL, func() []request {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(took)
	}
}

// keys sets the environment's AWS keys for the test.
func keys(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "AKID")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "token")
}

// TestQueue_receivesAndAcksSQSMessages: a receive long-polls the queue
// and returns its messages with their attributes and receipts, signed
// with the environment's keys; an ack deletes them ten per call.
func TestQueue_receivesAndAcksSQSMessages(t *testing.T) {
	// Arrange
	keys(t)
	endpoint, took := service(t,
		`{"Messages":[{"Body":"one","ReceiptHandle":"r1","MessageAttributes":{"subject":{"DataType":"String","StringValue":"svc"}}},{"Body":"two","ReceiptHandle":"r2"}]}`,
		`{"Successful":[]}`)
	q := aws.NewQueue(aws.Config{Region: "eu-west-1", Endpoint: endpoint, QueueURL: "https://sqs/q.fifo", Wait: time.Minute}, nil)
	acks := make([]bus.Delivery, 12)

	// Act
	ds, err := q.Receive(t.Context())
	ackErr := q.Ack(t.Context(), acks)

	// Assert
	if err != nil || ackErr != nil || len(ds) != 2 || string(ds[0].Body) != "one" || ds[0].Receipt != "r1" || ds[0].Attributes["subject"] != "svc" || string(ds[1].Body) != "two" {
		t.Fatalf("received %+v %v, ack %v; want both messages with their attributes and receipts", ds, err, ackErr)
	}
	reqs := took()
	var receive struct {
		QueueURL        string `json:"QueueUrl"`
		WaitTimeSeconds int
	}
	_ = json.Unmarshal([]byte(reqs[0].body), &receive)
	targets := []string{reqs[0].target, reqs[1].target, reqs[2].target}
	if !slices.Equal(targets, []string{"AmazonSQS.ReceiveMessage", "AmazonSQS.DeleteMessageBatch", "AmazonSQS.DeleteMessageBatch"}) || receive.QueueURL != "https://sqs/q.fifo" || receive.WaitTimeSeconds != 20 {
		t.Fatalf("called %v with %+v; want a 20 s receive of the queue, then two deletes", targets, receive)
	}
	if auth := reqs[0].header.Get("Authorization"); !strings.Contains(auth, "Credential=AKID/") || !strings.Contains(auth, "/eu-west-1/sqs/aws4_request") || reqs[0].header.Get("X-Amz-Security-Token") != "token" {
		t.Fatalf("signed %q; want the environment's keys for sqs in eu-west-1", auth)
	}
}

// TestTopic_publishesInBatchesOfTenAndTheirSize: a publish sends its
// messages in order, in batches of up to ten entries and 256 KiB, each
// keyed by its group and deduplicated by its ID.
func TestTopic_publishesInBatchesOfTenAndTheirSize(t *testing.T) {
	// Arrange
	keys(t)
	endpoint, took := service(t, `<PublishBatchResponse><PublishBatchResult><Successful/><Failed/></PublishBatchResult></PublishBatchResponse>`)
	topic := aws.NewTopic(aws.Config{Region: "us-east-1", Endpoint: endpoint, TopicARN: "arn:events.fifo"}, nil)
	var msgs []bus.Message
	for i := range 12 {
		msgs = append(msgs, bus.Message{Key: "root", ID: fmt.Sprint("id", i), Body: []byte(fmt.Sprint("m", i))})
	}
	msgs = append(msgs, bus.Message{Key: "root", ID: "big", Body: []byte(strings.Repeat("x", bus.MaxBody))}, bus.Message{Key: "root", ID: "big2", Body: []byte(strings.Repeat("y", bus.MaxBody))})

	// Act
	n, err := topic.Publish(t.Context(), msgs)

	// Assert
	var sizes []int
	var order []string
	for _, r := range took() {
		form, _ := url.ParseQuery(r.body)
		n := 0
		for ; form.Get(fmt.Sprintf("PublishBatchRequestEntries.member.%d.Id", n+1)) != ""; n++ {
			e := fmt.Sprintf("PublishBatchRequestEntries.member.%d.", n+1)
			if form.Get(e+"MessageGroupId") != "root" || form.Get("TopicArn") != "arn:events.fifo" {
				t.Fatalf("entry %s; want it keyed by its group, on the topic", form)
			}
			order = append(order, form.Get(e+"MessageDeduplicationId"))
		}
		sizes = append(sizes, n)
	}
	want := []string{"id0", "id1", "id2", "id3", "id4", "id5", "id6", "id7", "id8", "id9", "id10", "id11", "big", "big2"}
	if err != nil || n != len(msgs) || !slices.Equal(sizes, []int{10, 3, 1}) || !slices.Equal(order, want) {
		t.Fatalf("publish %d %v in batches %v, in order %v; want all in 10, 3, 1 in order", n, err, sizes, order)
	}
}

// TestTopic_aBatchTheTopicTookInPartCountsTheMessagesBeforeItsFirstRefusal:
// a publish whose second batch the topic refused entries of returns how
// many messages it took before the first it refused, and the refusal.
func TestTopic_aBatchTheTopicTookInPartCountsTheMessagesBeforeItsFirstRefusal(t *testing.T) {
	// Arrange
	keys(t)
	ok := `<PublishBatchResponse><PublishBatchResult><Failed/></PublishBatchResult></PublishBatchResponse>`
	refused := `<PublishBatchResponse><PublishBatchResult><Failed><member><Id>2</Id><Code>Throttled</Code></member><member><Id>1</Id><Code>Throttled</Code></member></Failed></PublishBatchResult></PublishBatchResponse>`
	endpoint, _ := service(t, ok, refused)
	var msgs []bus.Message
	for i := range 13 {
		msgs = append(msgs, bus.Message{Key: "root", ID: fmt.Sprint("id", i), Body: []byte("m")})
	}

	// Act
	n, err := aws.NewTopic(aws.Config{Region: "us-east-1", Endpoint: endpoint}, nil).Publish(t.Context(), msgs)

	// Assert
	if n != 11 || err == nil || !strings.Contains(err.Error(), "Throttled") {
		t.Fatalf("publish took %d, %v; want 11, then the refusal", n, err)
	}
}

// TestAdapters_failWithWhatAWSAnswered: a service's JSON or XML error, a
// batch's refused entries, an answer that does not decode and a
// transport that fails each fail the call with what went wrong.
func TestAdapters_failWithWhatAWSAnswered(t *testing.T) {
	// Arrange
	keys(t)
	one := []bus.Message{{Key: "k", ID: "i", Body: []byte("b")}}
	call := func(answer string, sns bool) error {
		endpoint, _ := service(t, answer)
		if sns {
			_, err := aws.NewTopic(aws.Config{Region: "us-east-1", Endpoint: endpoint}, nil).Publish(t.Context(), one)
			return err
		}
		_, err := aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: endpoint}, nil).Receive(t.Context())
		return err
	}
	hangsUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		_ = c.Close()
	}))
	t.Cleanup(hangsUp.Close)
	cut := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Length", "10")
		_, _ = io.WriteString(w, "{")
	}))
	t.Cleanup(cut.Close)

	// Act
	got := map[string]error{
		"QueueDoesNotExist":  call(`400 {"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"no queue"}`, false),
		"NotFound":           call(`404 <ErrorResponse><Error><Code>NotFound</Code><Message>no topic</Message></Error></ErrorResponse>`, true),
		"bad gateway":        call(`502 bad gateway`, false),
		"BatchEntryFailed":   call(`<PublishBatchResponse><PublishBatchResult><Failed><member><Id>0</Id><Code>InvalidParameter</Code></member></Failed></PublishBatchResult></PublishBatchResponse>`, true),
		"sns PublishBatch":   call(`not xml`, true),
		"sqs ReceiveMessage": call(`not json`, false),
		"EOF":                aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: hangsUp.URL}, nil).Ack(t.Context(), make([]bus.Delivery, 1)),
		"invalid character":  aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: "http://bad host"}, nil).Ack(t.Context(), make([]bus.Delivery, 1)),
	}
	_, got["unexpected EOF"] = aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: cut.URL}, nil).Receive(t.Context())
	endpoint, _ := service(t, `{"Failed":[{"Id":"0","Code":"ReceiptHandleIsInvalid","Message":"gone"}]}`)
	got["ReceiptHandleIsInvalid"] = aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: endpoint}, nil).Ack(t.Context(), make([]bus.Delivery, 1))

	// Assert
	for want, err := range got {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v; want an error naming it", want, err)
		}
	}
	if e, ok := errors.AsType[*aws.Error](got["QueueDoesNotExist"]); !ok || e.Status != http.StatusBadRequest || e.Message != "no queue" {
		t.Errorf("a JSON error is %#v; want its status, code and message", got["QueueDoesNotExist"])
	}
}

// TestCredentials_comeFromTheFirstSourceTheEnvironmentConfigures: a web
// identity token is exchanged at STS for the role, the container
// endpoint is read with its token, and with neither the instance
// metadata service gives its role's; temporary credentials are kept
// until shortly before they expire.
func TestCredentials_comeFromTheFirstSourceTheEnvironmentConfigures(t *testing.T) {
	// Arrange
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("jwt\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	later := time.Now().Add(time.Hour).UTC().Format(time.RFC3339)
	soon := time.Now().Add(time.Minute).UTC().Format(time.RFC3339)
	var mu sync.Mutex
	var seen []string
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Authorization")+r.Header.Get("X-aws-ec2-metadata-token")+string(body))
		mu.Unlock()
		switch r.URL.Path {
		case "/sts/":
			fmt.Fprintf(w, `<AssumeRoleWithWebIdentityResponse><AssumeRoleWithWebIdentityResult><Credentials><AccessKeyId>WEB</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken><Expiration>%s</Expiration></Credentials></AssumeRoleWithWebIdentityResult></AssumeRoleWithWebIdentityResponse>`, later)
		case "/ecs":
			fmt.Fprintf(w, `{"AccessKeyId":"ECS","SecretAccessKey":"s","Token":"t","Expiration":%q}`, soon)
		case "/latest/api/token":
			_, _ = io.WriteString(w, "imds-token")
		case "/latest/meta-data/iam/security-credentials/":
			_, _ = io.WriteString(w, "role\n")
		case "/latest/meta-data/iam/security-credentials/role":
			fmt.Fprintf(w, `{"Code":"Success","AccessKeyId":"EC2","SecretAccessKey":"s","Token":"t","Expiration":%q}`, later)
		}
	}))
	t.Cleanup(src.Close)
	endpoint, took := service(t, `{"Messages":[]}`)
	receive := func(env map[string]string, times int) {
		for _, k := range []string{"AWS_ACCESS_KEY_ID", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE"} {
			t.Setenv(k, env[k])
		}
		for k, v := range env {
			t.Setenv(k, v)
		}
		q := aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: endpoint}, nil)
		for range times {
			if _, err := q.Receive(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
	}
	t.Setenv("AWS_ENDPOINT_URL_STS", src.URL+"/sts")
	t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", src.URL)
	t.Setenv("AWS_ROLE_ARN", "arn:role")

	// Act
	receive(map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": token}, 2)
	receive(map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL + "/ecs", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": token}, 2)
	receive(nil, 1)

	// Assert
	var signed []string
	for _, r := range took() {
		_, cred, _ := strings.Cut(r.header.Get("Authorization"), "Credential=")
		signed = append(signed, cred[:3])
	}
	if !slices.Equal(signed, []string{"WEB", "WEB", "ECS", "ECS", "EC2"}) {
		t.Fatalf("signed with %v; want the web identity's twice, the container's twice and the instance's", signed)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{
		"POST /sts/ Action=AssumeRoleWithWebIdentity&RoleArn=arn%3Arole&RoleSessionName=tacklr&Version=2011-06-15&WebIdentityToken=jwt",
		"GET /ecs jwt", "GET /ecs jwt",
		"PUT /latest/api/token ", "GET /latest/meta-data/iam/security-credentials/ imds-token", "GET /latest/meta-data/iam/security-credentials/role imds-token",
	}
	if !slices.Equal(seen, want) {
		t.Fatalf("the sources saw %q; want %q", seen, want)
	}
}

// TestCredentials_aSourceThatFailsFailsTheCallNamingIt: a token file that
// is not there, a source that answers an error or no keys, and no source
// at all each fail the call naming the source.
func TestCredentials_aSourceThatFailsFailsTheCallNamingIt(t *testing.T) {
	// Arrange
	src := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/nokeys", "/latest/api/token":
			_, _ = io.WriteString(w, "{}")
		case "/garbled/":
			_, _ = io.WriteString(w, "<")
		default:
			w.WriteHeader(http.StatusForbidden)
		}
	}))
	t.Cleanup(src.Close)
	hangsUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		c, _, _ := w.(http.Hijacker).Hijack()
		_ = c.Close()
	}))
	t.Cleanup(hangsUp.Close)
	missing := filepath.Join(t.TempDir(), "missing")
	cases := []struct {
		want string
		env  map[string]string
	}{
		{"web identity token", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": missing}},
		{"web identity: POST 403", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": "/dev/null", "AWS_ENDPOINT_URL_STS": src.URL}},
		{"web identity: XML", map[string]string{"AWS_WEB_IDENTITY_TOKEN_FILE": "/dev/null", "AWS_ENDPOINT_URL_STS": src.URL + "/garbled"}},
		{"container credentials token", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL, "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE": missing}},
		{"container credentials: no AccessKeyId", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL + "/nokeys", "AWS_CONTAINER_AUTHORIZATION_TOKEN": "t"}},
		{"container credentials: GET 403", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": src.URL + "/forbidden"}},
		{"container credentials: parse", map[string]string{"AWS_CONTAINER_CREDENTIALS_FULL_URI": "http://bad host"}},
		{"instance role: GET 403", map[string]string{"AWS_EC2_METADATA_SERVICE_ENDPOINT": src.URL}},
		{"the instance metadata service", map[string]string{"AWS_EC2_METADATA_SERVICE_ENDPOINT": hangsUp.URL}},
	}
	vars := []string{"AWS_ACCESS_KEY_ID", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_ENDPOINT_URL_STS", "AWS_CONTAINER_CREDENTIALS_FULL_URI", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE", "AWS_CONTAINER_AUTHORIZATION_TOKEN", "AWS_EC2_METADATA_SERVICE_ENDPOINT"}

	for _, tc := range cases {
		for _, k := range vars {
			t.Setenv(k, tc.env[k])
		}

		// Act
		_, err := aws.NewQueue(aws.Config{Region: "us-east-1", Endpoint: src.URL}, nil).Receive(t.Context())

		// Assert
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: %v; want an error naming it", tc.want, err)
		}
	}
}
