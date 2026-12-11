package engine

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"sync"

	helix "github.com/helixdb/helix-db/sdks/go"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/ryanaldo34/tacklr/internal/harness"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/brain"
	"github.com/ryanaldo34/tacklr/internal/brain/embedder"
	"github.com/ryanaldo34/tacklr/internal/brain/helixgraph"
	"github.com/ryanaldo34/tacklr/internal/brain/postgres"
	"github.com/ryanaldo34/tacklr/internal/engine/registry"
	"github.com/ryanaldo34/tacklr/internal/mcp"
	"github.com/ryanaldo34/tacklr/internal/model"
	"github.com/ryanaldo34/tacklr/internal/model/anthropic"
	"github.com/ryanaldo34/tacklr/internal/model/openai"
	"github.com/ryanaldo34/tacklr/internal/wire/agenthost"
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
	"github.com/ryanaldo34/tacklr/sandbox"
)

// live is what the engine built from registrations' secrets for their
// sessions, by the bytes of its config: model clients, brains and sandbox
// clients. A registration's are built at its first use, and shared with a
// registration whose config for one is byte-equal. One closes once every
// registration that holds it hung up; a registration that hangs up hands
// its holds on to the active registration when its config for them is
// byte-equal.
type live struct {
	registry *registry.Server
	creds    credential.Credentials

	mu   sync.Mutex
	res  map[string]*resource
	held map[*registry.Registration]map[string]bool
}

// resource is one live client, how many registrations hold it, and how it
// closes.
type resource struct {
	users int
	value any
	close func()
}

// newLive is the live resources of r's registrations, whose sandbox
// clients answer their folders' credential requests from creds.
func newLive(r *registry.Server, creds credential.Credentials) *live {
	return &live{registry: r, creds: creds, res: map[string]*resource{}, held: map[*registry.Registration]map[string]bool{}}
}

// registered is reg with what its sessions run on, built from its
// manifest and secrets. It fails naming the secret of what it cannot
// build, never its value; the step that asked runs again.
func (l *live) registered(ctx context.Context, reg *registry.Registration) (*harness.Registered, error) {
	out := &harness.Registered{Registration: reg, Models: map[string]model.Model{}, MCP: mcp.Client{}}
	for _, n := range l.needs(reg, out) {
		v, err := l.get(ctx, reg, n.key, n.build)
		if err != nil {
			return nil, redact(err, reg.Secrets)
		}
		n.set(v)
	}
	return out, nil
}

// need is a resource a registration's sessions run on: its key, how it is
// built, and where out keeps it.
type need struct {
	key   string
	build func(context.Context) (any, func(), error)
	set   func(any)
}

// needs are what reg's sessions run on, which out keeps: a client of each
// model, the brain of its knowledge, and the client of its sandbox.
func (l *live) needs(reg *registry.Registration, out *harness.Registered) []need {
	var ns []need
	for _, m := range reg.Manifest.Models {
		p := reg.Secrets.Providers[m.Provider]
		ns = append(ns, need{
			key:   key("model", m.Model, m.Settings, p),
			build: func(context.Context) (any, func(), error) { return modelOf(m, p), func() {}, nil },
			set:   func(v any) { out.Models[m.Name], _ = v.(model.Model) },
		})
	}
	if k := reg.Manifest.Knowledge; k != nil {
		ns = append(ns, need{
			key:   key("brain", k.Store, k.Graph, k.Embedder, k.Kinds, k.Relations, reg.Secrets.Brain),
			build: func(ctx context.Context) (any, func(), error) { return brainOf(ctx, *k, *reg.Secrets.Brain) },
			set:   func(v any) { out.Brain, _ = v.(*brain.Engine) },
		})
	}
	if reg.Manifest.Sandbox {
		sup := reg.Secrets.Sandbox.Supervisors[0]
		ns = append(ns, need{
			key:   key("sandbox", sup),
			build: func(context.Context) (any, func(), error) { return sandboxOf(sup, l.creds) },
			set:   func(v any) { out.Sandbox, _ = v.(*sandbox.Client) },
		})
	}
	return ns
}

// get is the live value of key, which reg then holds: the one live, else
// the one build makes, which ends with ctx or once reg stops taking work.
// It fails with build's error.
func (l *live) get(ctx context.Context, reg *registry.Registration, key string, build func(context.Context) (any, func(), error)) (any, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	r, ok := l.res[key]
	if !ok {
		ctx, cancel := context.WithCancel(ctx)
		go func() {
			select {
			case <-reg.Done():
			case <-ctx.Done():
			}
			cancel()
		}()
		value, closer, err := build(ctx)
		cancel()
		if err != nil {
			return nil, err
		}
		r = &resource{value: value, close: closer}
		l.res[key] = r
	}
	l.hold(reg, key, r)
	return r.value, nil
}

// hold makes reg hold r, the resource of key, until it hangs up. Call it
// with l.mu held.
func (l *live) hold(reg *registry.Registration, key string, r *resource) {
	keys := l.held[reg]
	if keys == nil {
		keys = map[string]bool{}
		l.held[reg] = keys
		context.AfterFunc(reg.Context(), func() { l.release(reg) })
	}
	if !keys[key] {
		keys[key] = true
		r.users++
	}
}

// release ends reg's holds once it hung up: the active registration takes
// over each one its config shares, and each resource no registration
// holds any more closes.
func (l *live) release(reg *registry.Registration) {
	var shares []string
	active := l.registry.Active()
	if active != nil && active.Context().Err() == nil {
		for _, n := range l.needs(active, nil) {
			shares = append(shares, n.key)
		}
	}
	l.mu.Lock()
	var closing []func()
	for key := range l.held[reg] {
		r := l.res[key]
		if slices.Contains(shares, key) {
			l.hold(active, key, r)
		}
		if r.users--; r.users == 0 {
			delete(l.res, key)
			closing = append(closing, r.close)
		}
	}
	delete(l.held, reg)
	l.mu.Unlock()
	for _, c := range closing {
		c()
	}
}

// key is a resource's key: its kind and its config's bytes.
func key(kind string, config ...any) string {
	raw, _ := json.Marshal(config)
	return kind + ":" + string(raw)
}

// modelOf is the client of model id m.Model of provider p, at p's
// endpoint (empty: the provider's own), with m's settings.
func modelOf(m agenthost.Model, p agenthost.Provider) model.Model {
	st := m.Settings
	if p.Kind == "anthropic" {
		c := anthropic.New(nil).WithAPIKey(p.APIKey).WithModel(m.Model).WithEffort(st.Effort).WithMaxTokens(st.MaxTokens)
		if p.Endpoint != "" {
			c = c.WithURL(p.Endpoint)
		}
		return c
	}
	c := openai.New(nil).WithAPIKey(p.APIKey).WithModel(m.Model).WithReasoningSummary(st.ReasoningSummary).WithReasoningLevel(st.ReasoningLevel).WithProviderOnly(st.ProviderOnly...)
	if p.Endpoint != "" {
		c = c.WithURL(p.Endpoint)
	}
	return c
}

// brainOf opens the brain of k on the store and graph of s, embedding
// with s's embedder: the store set up for k's kinds, and the graph's
// indexes made. It fails naming the secret of the backend it cannot open.
func brainOf(ctx context.Context, k agenthost.Knowledge, s agenthost.BrainSecrets) (any, func(), error) {
	var embedding brain.Embedding
	dims := 0
	if e := k.Embedder; e != nil {
		embedding.Embedder = embedder.New(nil, s.Embedder.Endpoint, s.Embedder.APIKey, e.Model, e.Dimensions)
		dims = e.Dimensions
	}
	var specs []knowledge.KindSpec
	for name, kind := range k.Kinds {
		kind.Kind = name
		specs = append(specs, kind)
	}
	rels := make([]knowledge.RelationSpec, len(k.Relations))
	for i, r := range k.Relations {
		rels[i] = knowledge.RelationSpec(r)
	}
	opts := []brain.EngineOption{brain.WithKinds(specs...), brain.WithRelations(rels...)}
	var store brain.Store
	closer := func() {}
	switch k.Store.Kind {
	case "memory":
		mem := brain.NewMemoryStore()
		mem.Embedding = embedding
		store = mem
	default:
		pool, err := pgPool(s.Store.DSN, postgres.Options{EmbeddingDim: dims, Embedding: embedding})
		if err != nil {
			return nil, nil, fmt.Errorf("secrets.brain.store.dsn: %w", err)
		}
		pg, _ := postgres.Open(pool, postgres.Options{EmbeddingDim: dims, Embedding: embedding})
		if err := pg.Setup(ctx, specs...); err != nil {
			pool.Close()
			return nil, nil, fmt.Errorf("secrets.brain.store.dsn: %w", err)
		}
		store, closer = pg, pool.Close
	}
	switch g := k.Graph; {
	case g == nil:
	case g.Kind == "memory":
		opts = append(opts, brain.WithGraph(brain.NewMemoryGraph(brain.MemoryGraphOptions{Embedding: embedding, EdgeRelations: relationNames(rels)})))
	default:
		client, err := helix.NewClient(s.Graph.DSN)
		if err == nil {
			var graph *helixgraph.Graph
			if graph, err = helixgraph.Open(ctx, client, helixgraph.Options{Dimension: uint(dims), Embedding: embedding, EdgeRelations: relationNames(rels)}); err == nil {
				opts = append(opts, brain.WithGraph(graph))
			}
		}
		if err != nil {
			closer()
			return nil, nil, fmt.Errorf("secrets.brain.graph.dsn: %w", err)
		}
	}
	engine, err := brain.NewEngine(store, opts...)
	if err != nil {
		closer()
		return nil, nil, fmt.Errorf("knowledge.kinds: %w", err)
	}
	return engine, closer, nil
}

// pgPool is a pool on dsn configured for the brain store of opts.
func pgPool(dsn string, opts postgres.Options) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	_ = postgres.Configure(cfg, opts)
	return pgxpool.NewWithConfig(context.Background(), cfg)
}

// relationNames are the names of rels.
func relationNames(rels []knowledge.RelationSpec) []string {
	out := make([]string, len(rels))
	for i, r := range rels {
		out[i] = r.Relation
	}
	return out
}

// sandboxOf is the client of supervisor s, which it dials with s's
// client certificate, verifying it with s's CA and server name (empty:
// its address's host), and whose workers' folders get their credentials
// from creds.
func sandboxOf(s agenthost.Supervisor, creds credential.Credentials) (any, func(), error) {
	cert, err := tls.X509KeyPair([]byte(s.Cert), []byte(s.Key))
	if err != nil {
		return nil, nil, fmt.Errorf("secrets.sandbox.supervisors[0].cert and key: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(s.CA)) {
		return nil, nil, errors.New("secrets.sandbox.supervisors[0].ca holds no PEM certificate")
	}
	name := s.ServerName
	if name == "" {
		name, _, _ = net.SplitHostPort(s.Address)
	}
	return sandbox.NewClient(s.Address, &tls.Config{Certificates: []tls.Certificate{cert}, RootCAs: roots, ServerName: name, MinVersion: tls.VersionTLS13}, creds), func() {}, nil
}

// redact is err with every value of s in its text replaced, so an error a
// backend wrote with a DSN or a key in it names none.
func redact(err error, s agenthost.Secrets) error {
	text := err.Error()
	for _, v := range secretValues(s) {
		text = strings.ReplaceAll(text, v, "[redacted]")
	}
	return errors.New(text)
}

// secretValues are the values of s, its kinds aside.
func secretValues(s agenthost.Secrets) []string {
	raw, _ := json.Marshal(s)
	var tree any
	_ = json.Unmarshal(raw, &tree)
	var out []string
	var walk func(v any)
	walk = func(v any) {
		switch v := v.(type) {
		case string:
			out = append(out, v)
		case []any:
			for _, x := range v {
				walk(x)
			}
		case map[string]any:
			for k, x := range v {
				if k != "kind" {
					walk(x)
				}
			}
		}
	}
	walk(tree)
	return slices.DeleteFunc(out, func(v string) bool { return v == "" })
}
