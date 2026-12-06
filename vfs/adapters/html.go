package adapters

import "github.com/ryanaldo34/tacklr/vfs"

// Codecs are the Word and Excel codecs, for OpenVFS.WithCodecs.
func Codecs() []vfs.Codec {
	return []vfs.Codec{
		vfs.BlockCodec{Types: []string{DOCXMediaType}, Normalizer: DOCX{}},
		vfs.TabularCodec{Types: []string{XLSXMediaType}, Normalizer: XLSX{}},
	}
}
