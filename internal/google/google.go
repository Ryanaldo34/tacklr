// Package google holds what is Google-specific in the REST calls the vfs
// adapters make: the multipart upload. Packages drive, docs and sheets hold
// the wire types: the subset of each API's JSON the adapters read and write.
package google

import (
	"bytes"
	"context"
	"mime/multipart"
	"net/textproto"
	"net/url"

	"github.com/ryanaldo34/tacklr/internal/rest"
)

// Upload sends meta and media as one multipart/related upload through c and
// decodes the reply into out.
func Upload(ctx context.Context, c rest.Client, method, path string, q url.Values, meta any, mediaMIME string, media []byte, out any) error {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	part, _ := mw.CreatePart(textproto.MIMEHeader{"Content-Type": {"application/json; charset=UTF-8"}})
	_, _ = part.Write(rest.Encode(meta))
	part, _ = mw.CreatePart(textproto.MIMEHeader{"Content-Type": {mediaMIME}})
	_, _ = part.Write(media)
	_ = mw.Close()
	q.Set("uploadType", "multipart")
	return c.Send(ctx, method, path, q, "multipart/related; boundary="+mw.Boundary(), body.Bytes(), out)
}
