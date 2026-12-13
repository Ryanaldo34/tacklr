package vfs

import (
	"cmp"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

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
	call := cached(gatewayCall(api))
	members := make([]Member, 0, len(mounts))
	for _, m := range mounts {
		p := callProvider{call: call, base: gw.FileCall{Mount: m.Name}, ahead: readAhead}
		member := At(m.Name, func(context.Context, Slot) (Provider, error) { return p, nil })
		if !m.Writable {
			member = member.ReadOnly()
		}
		members = append(members, member)
	}
	return Tree(members...).WithCodecs(append([]Codec{docsCodec{}, sheetsCodec{}}, codecs...)...)(ctx, "", Request{})
}

// gatewayCall is a file call as one files API request of api: a read's
// result has the size of the file as the gateway opened it, from the
// reply's Content-Range.
func gatewayCall(api rest.Client) call {
	return func(ctx context.Context, c gw.FileCall, data []byte) (gw.FileResult, []byte, error) {
		q := url.Values{gw.QueryMount: {c.Mount}, gw.QueryPath: {c.Path}}
		var r gw.FileResult
		switch c.Op {
		case gw.OpStat:
			return r, nil, api.Call(ctx, http.MethodGet, gw.StatPath, q, nil, &r.Info)
		case gw.OpList:
			return r, nil, api.Call(ctx, http.MethodGet, gw.ListPath, q, nil, &r.Entries)
		case gw.OpRead:
			res, err := api.Media(ctx, gw.ReadPath, q, http.Header{"Range": {rangeHeader(c.Off, c.N)}})
			if err != nil {
				return r, nil, err
			}
			defer res.Body.Close()
			_, total, _ := strings.Cut(res.Header.Get("Content-Range"), "/")
			r.Size, _ = strconv.ParseInt(total, 10, 64)
			out, err := io.ReadAll(res.Body)
			return r, out, err
		case gw.OpWrite:
			return r, nil, api.Send(ctx, http.MethodPut, gw.WritePath, q, "application/octet-stream", data, nil)
		case gw.OpMkdir:
			return r, nil, api.Call(ctx, http.MethodPost, gw.MkdirPath, q, nil, nil)
		default:
			return r, nil, api.Call(ctx, http.MethodPost, gw.RemovePath, q, nil, nil)
		}
	}
}

// gatewayError is the error of a files API reply that failed.
func gatewayError(e *rest.Error) error {
	var reply gw.Error
	_ = json.Unmarshal(e.Body, &reply)
	reply.Message = cmp.Or(reply.Message, e.Error())
	return errorFrom(reply)
}
