package aws

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/ryanaldo34/tacklr/engine/internal/awsauth"
)

// TestSign_matchesAWSsTestSuite: requests of the AWS Signature Version 4
// test suite get the suite's signatures.
func TestSign_matchesAWSsTestSuite(t *testing.T) {
	t.Parallel()
	at := time.Date(2015, 8, 30, 12, 36, 0, 0, time.UTC)
	key := awsauth.Credentials{ID: "AKIDEXAMPLE", Secret: "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"}
	for name, tc := range map[string]struct {
		method, url, contentType, body, want string
	}{
		"get-vanilla": {http.MethodGet, "https://example.amazonaws.com/", "", "",
			"AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"},
		"get-vanilla-query-order-key-case": {http.MethodGet, "https://example.amazonaws.com/?Param2=value2&Param1=value1", "", "",
			"AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=host;x-amz-date, Signature=b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"},
		"post-x-www-form-urlencoded": {http.MethodPost, "https://example.amazonaws.com/", "application/x-www-form-urlencoded", "Param1=value1",
			"AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=content-type;host;x-amz-date, Signature=ff11897932ad3f4e8b18135d722051e5ac45fc38421b1da7b9d196a0fe09473a"},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			// Arrange
			r, err := http.NewRequest(tc.method, tc.url, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			if tc.contentType != "" {
				r.Header.Set("Content-Type", tc.contentType)
			}

			// Act
			sign(r, []byte(tc.body), key, "us-east-1", "service", at)

			// Assert
			if got := r.Header.Get("Authorization"); got != tc.want {
				t.Fatalf("signed %s\nwant %s", got, tc.want)
			}
		})
	}
}
