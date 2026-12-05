package tacklr

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/ryanaldo34/tacklr/message"
	"github.com/ryanaldo34/tacklr/session"
	"github.com/ryanaldo34/tacklr/telemetry"
)

// pressure is the tokens a request on a window of size tokens may fill
// before the window collapses.
func pressure(size int) int {
	return int(float64(size) * pressureRatio)
}

// nearPressure reports whether a request whose bound is bound tokens may
// reach the pressure of a window of size tokens: only then is it counted
// before it commits.
func nearPressure(bound, size int) bool {
	return bound >= pressure(size)
}

// pressureRatio is the fraction of the window's size a commit may fill
// before the window collapses into one summary. A collapse leaves the
// window small, so the exact value matters little.
const pressureRatio = 0.85

// requestCount is a provider's input token count for one model request,
// and how many window messages that request carried. Zero is no count.
type requestCount struct {
	Tokens   int `json:"tokens"`
	Messages int `json:"messages"`
}

// fit is st with round appended. counted is the provider's count of the
// request the round's reply answered, which carried the window as it is;
// zero is no count. Over the pressure the window first collapses:
// everything after the protected prefix (an earlier summary too) is
// archived and replaced by one summary. The window is then small, so the
// next rounds append without collapsing. A round still over the window's
// size has its largest results cut.
func (a *Harness) fit(ctx context.Context, st State, round []*message.Message, counted int) (State, error) {
	msgs, count, size := st.Window, st.count, int(a.opts.MaxWindowSize)
	if counted > 0 {
		count = requestCount{Tokens: counted, Messages: len(msgs)}
	}
	if !nearPressure(a.bound(count, msgs, round), size) {
		return st.withWindow(slices.Concat(msgs, round), count), nil
	}
	threshold := pressure(size)
	collapsed := false
	round = slices.Clone(round)
	full, kept := map[int]string{}, map[int]int{}
	for {
		n, err := a.measure(ctx, count, msgs, round)
		if err != nil {
			return st, err
		}
		if !collapsed && n > threshold && len(msgs) > protectedPrefixLen(msgs) {
			if msgs, err = a.collapse(ctx, msgs, len(msgs)); err != nil {
				return st, err
			}
			collapsed, count, round = true, requestCount{}, withoutReasoning(round)
			continue
		}
		if n <= size {
			break
		}
		i := largestResult(round, kept)
		if i < 0 {
			return st, fmt.Errorf("%w: the round needs %d tokens and the context window holds %d", ErrFailed, n, size)
		}
		if _, ok := full[i]; !ok {
			full[i], kept[i] = round[i].Content, len(round[i].Content)
		}
		cut := *round[i]
		cut.Content, kept[i] = cutText(full[i], int(int64(kept[i])*int64(size)/int64(n)))
		round[i] = &cut
	}
	return st.withWindow(slices.Concat(msgs, round), count), nil
}

// refit collapses st's window after the provider refused a request on it
// as over the context window, although its count or bound was under. The
// messages after the protected prefix that the last counted request
// carried become one summary: the provider took that request, so the
// summary request fits. The messages after it stay. With no count,
// everything after the prefix becomes the summary. A window with nothing
// to collapse fails with session.ErrContextLength.
func (a *Harness) refit(ctx context.Context, st State) (State, error) {
	keep := protectedPrefixLen(st.Window)
	end := st.count.Messages
	if end <= keep {
		end = len(st.Window)
	}
	if end <= keep {
		return st, fmt.Errorf("%w: the window has nothing to collapse", session.ErrContextLength)
	}
	msgs, err := a.collapse(ctx, st.Window, end)
	if err != nil {
		return st, err
	}
	return st.withWindow(msgs, requestCount{}), nil
}

// installPlan is st with the window set to its first user message and the
// plan document.
func installPlan(st State) (State, error) {
	if st.Document == "" {
		return st, fmt.Errorf("install plan document: no plan document")
	}
	return st.withWindow([]*message.Message{st.Window[0], planDocument(st.Document)}, requestCount{}), nil
}

// collapse archives msgs[keep:end] and replaces it with one summary of
// msgs[:end], where keep is the protected prefix.
func (a *Harness) collapse(ctx context.Context, msgs []*message.Message, end int) ([]*message.Message, error) {
	slog.InfoContext(ctx, "context window over pressure, collapsing it into a summary",
		"area", telemetry.AreaModelTasks, "max_size", a.opts.MaxWindowSize, "messages", end)
	keep := protectedPrefixLen(msgs)
	kept, err := a.archive(ctx, msgs[keep:end])
	if err != nil {
		return nil, err
	}
	text, err := a.summarize(ctx, msgs[:end])
	if err != nil {
		return nil, err
	}
	content := contextSummaryPrefix + text
	if kept {
		content += "\n\n" + searchableHistoryNote
	}
	return slices.Concat(msgs[:keep], []*message.Message{{Role: message.RoleDeveloper, Content: content}}, withoutReasoning(msgs[end:])), nil
}

// withoutReasoning is msgs without their reasoning. A collapse drops the
// reasoning of the messages it keeps: that reasoning is about messages
// the summary replaced, which the model no longer sees.
func withoutReasoning(msgs []*message.Message) []*message.Message {
	return slices.DeleteFunc(slices.Clone(msgs), func(m *message.Message) bool { return m != nil && m.Role == message.RoleReasoning })
}

// bound is an upper bound on the input tokens of a request with msgs and
// round: count's tokens, plus the encoded size of the messages after the
// ones it counted. With no count, it is the encoded size of the whole
// request (ModelRequest.encodedSize).
func (a *Harness) bound(count requestCount, msgs, round []*message.Message) int {
	if count.Tokens == 0 {
		return a.request(slices.Concat(msgs, round)).encodedSize()
	}
	return count.Tokens + messagesSize(msgs[count.Messages:]) + messagesSize(round)
}

// measure is the input tokens of a request with msgs and round: the
// provider's count, or the bound when the provider cannot count.
func (a *Harness) measure(ctx context.Context, count requestCount, msgs, round []*message.Message) (int, error) {
	if !a.cannotCount.Load() {
		n, err := a.opts.Model.CountTokens(ctx, a.request(slices.Concat(msgs, round)))
		if err == nil {
			return n, nil
		}
		if !errors.Is(err, ErrCannotCount) {
			return 0, fmt.Errorf("count tokens: %w", err)
		}
		slog.InfoContext(ctx, "the model cannot count tokens; requests are sized from the usage the provider reports",
			"area", telemetry.AreaModelTasks, "error", err)
		a.cannotCount.Store(true)
	}
	return a.bound(count, msgs, round), nil
}

// largestResult is the index of the round's largest tool result that
// still has text, or -1. kept is how much of each result a cut left.
func largestResult(round []*message.Message, kept map[int]int) int {
	size := func(j int) int {
		if k, ok := kept[j]; ok {
			return k
		}
		return len(round[j].Content)
	}
	i := -1
	for j, m := range round {
		if m.Role == message.RoleTool && size(j) > 0 && (i < 0 || size(j) > size(i)) {
			i = j
		}
	}
	return i
}

// cutText is the first keep bytes of full, back to a rune boundary, and a
// note that it was cut and how to see the rest. It returns the bytes kept.
func cutText(full string, keep int) (string, int) {
	keep = min(keep, len(full))
	for keep > 0 && keep < len(full) && !utf8.RuneStart(full[keep]) {
		keep--
	}
	return full[:keep] + truncationNote(keep, len(full)), keep
}

// messagesSize is the encoded size in bytes of msgs.
func messagesSize(msgs []*message.Message) int {
	n := 0
	for _, m := range msgs {
		raw, _ := json.Marshal(m) // a Message is plain data
		n += len(raw)
	}
	return n
}

// protectedPrefixLen is what a collapse keeps: the first user message, and
// the plan document after it.
func protectedPrefixLen(msgs []*message.Message) int {
	if len(msgs) > 1 && IsPlanDocument(msgs[1]) {
		return 2
	}
	return min(len(msgs), 1)
}

// truncationNote ends a cut result: how much of it is left, and what the
// agent does for the rest.
func truncationNote(kept, total int) string {
	return fmt.Sprintf("\n\n[Output truncated to fit the context window: kept the first %d of %d bytes. Run a narrower command or query to see the rest.]", kept, total)
}

// planDocumentPrefix identifies durable plan messages so a collapse keeps
// them.
const planDocumentPrefix = "PROJECT PLAN\n────────────\n"

// IsPlanDocument reports the durable PROJECT PLAN developer message.
func IsPlanDocument(m *message.Message) bool {
	return m != nil && strings.HasPrefix(m.Content, planDocumentPrefix)
}

func planDocument(raw string) *message.Message {
	return &message.Message{Role: message.RoleDeveloper, Content: planDocumentPrefix + raw}
}

// contextSummaryPrefix heads the summary a collapse writes.
const contextSummaryPrefix = "CONVERSATION SUMMARY\n────────────\n"

// searchableHistoryNote ends a summary when the collapsed messages are
// kept.
const searchableHistoryNote = "The full earlier conversation is saved. Use the search tool to find its exact messages, and open to read one."

// continuePlanNudge ends a handoff while todos are open, so the next turn
// keeps calling tools instead of ending.
const continuePlanNudge = `The plan still has incomplete todos. Continue executing now: work the in-progress todo (or the next pending one), call tools as needed, and do not stop for user confirmation. Do not restate the handoff; act on the next todo.`
