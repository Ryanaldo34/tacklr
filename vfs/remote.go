package vfs

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"

	"github.com/ryanaldo34/tacklr/credential"
	"github.com/ryanaldo34/tacklr/internal/rest"
	gw "github.com/ryanaldo34/tacklr/internal/wire/gateway"
)

// OpenGateway opens the tree that the file gateway at base, an https URL
// ending in "/", serves for grant: one member for each of the grant's
// mounts, read-only unless the gateway takes changes to it, with the
// codecs of Drive's native documents and codecs. Each provider call is one
// files API request through httpClient, which carries the TLS the gateway
// verifies and, for one trace across both, telemetry.Transport.
//
// The tree keeps the answers of Stat and ReadDir, and drops them all at
// each change made through it: a tree sees what changed elsewhere only
// once it opens again. A gateway's error comes back as the vfs sentinel
// error it was there, a lapsed credential as a *credential.Expired, and
// any other error with its message.
func OpenGateway(ctx context.Context, base, grant string, httpClient *http.Client, codecs ...Codec) (*MountSession, error) {
	api := rest.Client{Base: base, HTTP: httpClient, Header: http.Header{gw.GrantHeader: {grant}}, MapError: gatewayError}
	var mounts []gw.Mount
	if err := api.Call(ctx, http.MethodGet, gw.MountsPath, nil, nil, &mounts); err != nil {
		return nil, err
	}
	known := &gatewayCache{stats: map[string]FileInfo{}, lists: map[string][]DirEntry{}}
	members := make([]Member, 0, len(mounts))
	for _, m := range mounts {
		p := gatewayProvider{api: api, mount: m.Name, known: known}
		member := At(m.Name, func(context.Context, Slot) (Provider, error) { return p, nil })
		if !m.Writable {
			member = member.ReadOnly()
		}
		members = append(members, member)
	}
	return Tree(members...).WithCodecs(append([]Codec{docsCodec{}, sheetsCodec{}}, codecs...)...)(ctx, "", Request{})
}

// gatewayError is the error of a files API reply that failed.
func gatewayError(e *rest.Error) error {
	var reply gw.Error
	_ = json.Unmarshal(e.Body, &reply)
	if reply.Code == gw.CodeExpired {
		return &credential.Expired{Credentials: reply.Expired}
	}
	for _, s := range coded {
		if reply.Code != "" && s.Error() == reply.Code {
			return fmt.Errorf("%w%s", s, strings.TrimPrefix(reply.Message, reply.Code))
		}
	}
	return errors.New(cmp.Or(reply.Message, e.Error()))
}

// gatewayCache is what the providers of one gateway tree know of their
// mounts' files, by mount and path. Each change through the tree starts a
// generation (gen): an answer asked for in an earlier one is not kept, so
// a read that raced a change cannot outlive it.
type gatewayCache struct {
	mu    sync.Mutex
	gen   uint64
	stats map[string]FileInfo
	lists map[string][]DirEntry
}

// forget drops everything the tree knows.
func (c *gatewayCache) forget() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	clear(c.stats)
	clear(c.lists)
}

// gatewayProvider is one mount of a gateway tree.
type gatewayProvider struct {
	api   rest.Client
	mount string
	known *gatewayCache
}

// Stat implements Provider.
func (p gatewayProvider) Stat(ctx context.Context, name string) (FileInfo, error) {
	key := path.Join(p.mount, name)
	p.known.mu.Lock()
	st, ok := p.known.stats[key]
	gen := p.known.gen
	p.known.mu.Unlock()
	if ok {
		return st, nil
	}
	var got gw.FileInfo
	if err := p.api.Call(ctx, http.MethodGet, gw.StatPath, p.query(name), nil, &got); err != nil {
		return FileInfo{}, err
	}
	p.known.mu.Lock()
	defer p.known.mu.Unlock()
	if p.known.gen == gen {
		p.known.stats[key] = FileInfo(got)
	}
	return FileInfo(got), nil
}

// Open implements Provider: each window of its reads is one ranged read
// request, and the first, which Open makes, names the size of the file as
// the gateway opened it (a Google Doc's is the size of its API's JSON, not
// its stat's).
func (p gatewayProvider) Open(ctx context.Context, name string) (File, error) {
	st, err := p.Stat(ctx, name)
	if err != nil {
		return nil, err
	}
	fetch := func(ctx context.Context, off, n int64) (*http.Response, error) {
		return p.api.Media(ctx, gw.ReadPath, p.query(name), http.Header{"Range": {rangeHeader(off, n)}})
	}
	res, err := fetch(ctx, 0, readAhead)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	_, total, _ := strings.Cut(res.Header.Get("Content-Range"), "/")
	st.Size, _ = strconv.ParseInt(total, 10, 64)
	win, err := io.ReadAll(io.LimitReader(res.Body, readAhead))
	if err != nil {
		return nil, err
	}
	return &remoteFile{info: st, win: win, fetch: func(ctx context.Context, off, n int64) (io.ReadCloser, error) {
		res, err := fetch(ctx, off, n)
		if err != nil {
			return nil, err
		}
		return rangeBody(res, off, n)
	}}, nil
}

// Put implements Provider.
func (p gatewayProvider) Put(ctx context.Context, name string, data []byte) error {
	defer p.known.forget()
	return p.api.Send(ctx, http.MethodPut, gw.WritePath, p.query(name), "application/octet-stream", data, nil)
}

// ReadDir implements Provider.
func (p gatewayProvider) ReadDir(ctx context.Context, name string) ([]DirEntry, error) {
	key := path.Join(p.mount, name)
	p.known.mu.Lock()
	ents, ok := p.known.lists[key]
	gen := p.known.gen
	p.known.mu.Unlock()
	if ok {
		return ents, nil
	}
	var got []gw.DirEntry
	if err := p.api.Call(ctx, http.MethodGet, gw.ListPath, p.query(name), nil, &got); err != nil {
		return nil, err
	}
	ents = make([]DirEntry, len(got))
	for i, e := range got {
		ents[i] = DirEntry(e)
	}
	p.known.mu.Lock()
	defer p.known.mu.Unlock()
	if p.known.gen == gen {
		p.known.lists[key] = ents
	}
	return ents, nil
}

// Remove implements Provider.
func (p gatewayProvider) Remove(ctx context.Context, name string) error {
	defer p.known.forget()
	return p.api.Call(ctx, http.MethodPost, gw.RemovePath, p.query(name), nil, nil)
}

// MkdirAll implements Provider.
func (p gatewayProvider) MkdirAll(ctx context.Context, name string) error {
	defer p.known.forget()
	return p.api.Call(ctx, http.MethodPost, gw.MkdirPath, p.query(name), nil, nil)
}

// query names the file name of the provider's mount to the gateway.
func (p gatewayProvider) query(name string) url.Values {
	return url.Values{gw.QueryMount: {p.mount}, gw.QueryPath: {name}}
}
