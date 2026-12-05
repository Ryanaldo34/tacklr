package anthropic

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/ryanaldo34/tacklr/internal/provider"
	"github.com/ryanaldo34/tacklr/session"
)

// apiError is the error object of an error answer or an error event.
type apiError struct {
	Type    string `json:"type"`
	Message string `json:"message"`
}

// classifyStatus is the error of an HTTP error answer.
func classifyStatus(status int, body []byte) error {
	var answer struct {
		Error *apiError `json:"error"`
	}
	if json.Unmarshal(body, &answer) != nil || answer.Error == nil {
		answer.Error = &apiError{Message: string(body)}
	}
	return classifyError(status, answer.Error)
}

// streamStatus is the HTTP status of an error event's type: the status
// the API answers the same error with before a stream starts.
var streamStatus = map[string]int{"rate_limit_error": http.StatusTooManyRequests, "api_error": http.StatusInternalServerError, "overloaded_error": 529}

// classifyError is the error of a failed request: a request over the
// context window is session.ErrContextLength, else *provider.APIStatusError.
func classifyError(status int, e *apiError) error {
	failed := &provider.APIStatusError{Status: status, Body: e.Message, Code: e.Type}
	msg := strings.ToLower(e.Message)
	if status == http.StatusRequestEntityTooLarge || e.Type == "request_too_large" ||
		strings.Contains(msg, "prompt is too long") || strings.Contains(msg, "exceed context limit") {
		return fmt.Errorf("%w: %w", session.ErrContextLength, failed)
	}
	return failed
}
