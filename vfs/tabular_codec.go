package vfs

import "context"

// SheetNormalizer converts a workbook format to []Sheet.
type SheetNormalizer interface {
	DecodeSheets(ctx context.Context, path, mediaType string, data []byte) ([]Sheet, []NamedRange, error)
}

// TabularCodec adapts a SheetNormalizer to the VFS codec registry.
// Decode yields a grid checkout.
type TabularCodec struct {
	Types      []string
	Normalizer SheetNormalizer
}

func (c TabularCodec) MediaTypes() []string { return c.Types }

func (c TabularCodec) Decode(ctx context.Context, virtualPath, mediaType string, data []byte) (Document, error) {
	sheets, named, err := c.Normalizer.DecodeSheets(ctx, virtualPath, mediaType, data)
	if err != nil {
		return nil, err
	}
	return adoptTabularDocument(virtualPath, mediaType, sheets, named)
}

// SheetsCodec decodes the JSON of the Sheets API (spreadsheets.get with
// grid data) into a grid document.
type SheetsCodec struct{}

func (SheetsCodec) MediaTypes() []string {
	return []string{mimeGoogleSpreadsheet}
}

func (SheetsCodec) Decode(ctx context.Context, virtualPath, mediaType string, data []byte) (Document, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sheets, named, err := decodeSheetsJSON(data)
	if err != nil {
		return nil, err
	}
	return adoptTabularDocument(virtualPath, mediaType, sheets, named)
}
