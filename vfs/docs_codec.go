package vfs

import "context"

// DocsCodec decodes the JSON of the Docs API (documents.get with every
// tab) into a rich document. It does not implement IdentityCodec.
type DocsCodec struct{}

// MediaTypes implements Codec.
func (DocsCodec) MediaTypes() []string {
	return []string{mimeGoogleDocument}
}

// Decode implements Codec.
func (DocsCodec) Decode(ctx context.Context, virtualPath, mediaType string, data []byte) (Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return decodeDocsJSON(virtualPath, mediaType, data)
}
