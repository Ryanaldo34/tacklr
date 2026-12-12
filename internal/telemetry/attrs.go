package telemetry

// A turn is one trace, from the caller's request to the answer, across
// every process and runtime it touches:
//
//	invoke_agent {agent}        INTERNAL the turn (gen_ai.* invoke_agent)
//	  chat {model}              CLIENT   one model request (gen_ai.* chat)
//	  execute_tool {tool}       INTERNAL one tool call (gen_ai.* execute_tool)
//	  tacklr.context.handoff    INTERNAL a plan handoff, with its model request
//	  invoke_agent {specialist} INTERNAL a child session's turn
//
// The span names of the turn, the model request and the tool call are the
// OpenTelemetry GenAI semantic conventions'. Each name is the operation
// and its static target, so names stay few.
//
// Attributes on spans are static and searchable: identifiers, closed enums,
// and the outcome and error.type set at the end. Values that change within
// an operation or are free text (lengths, counts, error messages, answers)
// go on span-correlated logs (EmitEvent, slog with the context), never on
// spans. Metric labels are closed enums and configuration ids only: never
// a session id.

// GenAI operation names (gen_ai.operation.name), which name their spans.
const (
	OperationInvokeAgent = "invoke_agent"
	OperationChat        = "chat"
	OperationExecuteTool = "execute_tool"
)

// Attribute keys of the OpenTelemetry semantic conventions.
// https://opentelemetry.io/docs/specs/semconv/gen-ai/
const (
	AttrGenAIOperationName    = "gen_ai.operation.name"
	AttrGenAIProviderName     = "gen_ai.provider.name"
	AttrGenAIRequestModel     = "gen_ai.request.model"
	AttrGenAIAgentName        = "gen_ai.agent.name"
	AttrGenAIConversationID   = "gen_ai.conversation.id"
	AttrGenAIToolName         = "gen_ai.tool.name"
	AttrGenAIToolCallID       = "gen_ai.tool.call.id"
	AttrGenAIToolType         = "gen_ai.tool.type"
	AttrGenAITokenType        = "gen_ai.token.type"
	AttrGenAIInputTokens      = "gen_ai.usage.input_tokens"
	AttrGenAIOutputTokens     = "gen_ai.usage.output_tokens"
	AttrGenAICachedTokens     = "gen_ai.usage.cached_tokens"
	AttrGenAICacheWriteTokens = "gen_ai.usage.cache_write_tokens"
	AttrErrorType             = "error.type"
	AttrHTTPStatus            = "http.response.status_code"
)

// Tacklr's own attribute keys (static identifiers and closed enums).
const (
	AttrToolNS = "tacklr.tool.namespace"
	// AttrToolInstruction is the instruction a call ran under: run, ask
	// or deny.
	AttrToolInstruction = "tacklr.tool.instruction"
	// AttrToolRewritten says a Middleware's After changed the call's
	// result.
	AttrToolRewritten = "tacklr.tool.rewritten"
	AttrModelPhase    = "tacklr.model.phase"
	AttrOutcome       = "tacklr.outcome"
	// AttrErrorCode is the provider's error code.
	AttrErrorCode = "tacklr.error.code"
	// AttrAgentHostName is the name of an agent host a registration serves.
	AttrAgentHostName = "tacklr.agent_host.name"
	// AttrHookType is the type of a host hook the engine asks its agent
	// host.
	AttrHookType = "tacklr.hook.type"
)

// SpanRegister is the span of an agent host's registration with its engine, on
// both sides.
const SpanRegister = "register"

// GenAI provider values (closed enum).
const (
	GenAIProviderAnthropic = "anthropic"
	GenAIProviderOpenAI    = "openai"
	GenAIProviderUnknown   = "unknown"
)

// GenAI tool types (gen_ai.tool.type): a host's function, or a tool an MCP
// server provides.
const (
	ToolTypeFunction  = "function"
	ToolTypeExtension = "extension"
)

// The error.type values telemetry gives on its own: an error of another
// class names it (ClassedError).
const (
	ErrorClassCancelled = "cancelled"
	ErrorClassTimeout   = "timeout"
	ErrorClassOther     = "other"
)

// Log event names (OTel Logs Record.SetEventName): what happened within an
// operation, with its dynamic values as attributes.
const (
	// EventProviderFailed is the error of a model request that failed.
	EventProviderFailed = "provider.failed"
	EventToolFailed     = "tool.failed"
	// EventToolInstruction is the reason middleware gave a call's ask or
	// deny.
	EventToolInstruction = "tool.instruction"
)

// Attribute keys on log events (dynamic values).
const (
	EventAttrError  = "error"
	EventAttrReason = "reason"
)

// Area values for the "area" field of Tacklr's slog records: which part of
// Tacklr logged it.
const (
	AreaRuntime    = "runtime"
	AreaHarness    = "harness"
	AreaModelTasks = "model_tasks"
	AreaAgentHost  = "agent_host"
)

// Outcome values for AttrOutcome.
const (
	OutcomeOK        = "ok"
	OutcomeError     = "error"
	OutcomeCancelled = "cancelled"
	OutcomeParked    = "parked"
	OutcomeExpired   = "expired"
	// OutcomeInterrupted is a turn the user interrupted, which waits for a
	// prompt to resume it.
	OutcomeInterrupted = "interrupted"
	// OutcomeLost is a tool call whose agent host was lost before it ended:
	// it runs again on a new stream.
	OutcomeLost = "lost"
	// OutcomeRegistered, OutcomeRefused, OutcomeReplaced and OutcomeHangup
	// are how an agent host registration went: installed, refused as invalid,
	// replaced by a newer one, or ended by its control stream ending.
	OutcomeRegistered = "registered"
	OutcomeRefused    = "refused"
	OutcomeReplaced   = "replaced"
	OutcomeHangup     = "hangup"
)

// Metric names. The model's are the semantic conventions'
// (gen_ai.client.*). Prometheus export writes '.' as '_'.
const (
	MetricToolCalls     = "tacklr.tool.calls"
	MetricToolDuration  = "tacklr.tool.duration"
	MetricModelDuration = "gen_ai.client.operation.duration"
	MetricTokenUsage    = "gen_ai.client.token.usage"
	// MetricAgentHostRegistrations counts agent host registrations by outcome.
	MetricAgentHostRegistrations = "tacklr.agent_host.registration.total"
	// MetricAgentHostRegistered is 1 while an agent host is registered, else 0.
	MetricAgentHostRegistered = "tacklr.agent_host.registered"
	// MetricAgentHostFailures counts the steps the agent host failed,
	// which run again, by reason: its stream was lost, or what its
	// registration configures could not be built.
	MetricAgentHostFailures = "tacklr.agent_host.failure.total"
	// MetricBusFailures counts the publishes on the engine's event bus
	// that failed, which run again, by reason.
	MetricBusFailures = "tacklr.bus.failure.total"
	// MetricQueueFailures counts the receives and acks of the engine's
	// command queue that failed, by op.
	MetricQueueFailures = "tacklr.queue.failure.total"
)

// Metric label keys: closed enums and configuration ids only, never free
// text or a session id.
const (
	LabelAgent      = AttrGenAIAgentName
	LabelOutcome    = "outcome"
	LabelReason     = "reason"
	LabelTool       = AttrGenAIToolName
	LabelToolNS     = AttrToolNS
	LabelStatus     = "status"
	LabelModelPhase = AttrModelPhase
	LabelErrorType  = AttrErrorType
)
