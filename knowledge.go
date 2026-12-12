package tacklr

import (
	"github.com/ryanaldo34/tacklr/internal/wire/knowledge"
)

// The knowledge data an agent host and an app name: the scope of a
// session's knowledge, the catalogs of its kinds and relations, and the
// records a run's knowledge calls (CallContext.SearchKnowledge and the
// others) and Client.Ingest carry.
type (
	// Namespace is an ordered list of name and value pairs that scopes
	// knowledge, broadest first (org, then workspace).
	Namespace = knowledge.Namespace
	// Attr is one name and value pair of a Namespace.
	Attr = knowledge.Attr
	// KindCatalog is the registered kinds of records, by name.
	KindCatalog = knowledge.KindCatalog
	// KindSpec is one kind of record: its description and fields.
	KindSpec = knowledge.KindSpec
	// FieldSpec is one field of a kind.
	FieldSpec = knowledge.FieldSpec
	// FieldType is the type of a field.
	FieldType = knowledge.FieldType
	// RelationSpec is one registered relation between kinds.
	RelationSpec = knowledge.RelationSpec
	// KnowledgePage is one page of search or related results.
	KnowledgePage = knowledge.Page
	// KnowledgeOpened is a record read in full.
	KnowledgeOpened = knowledge.Opened
	// KnowledgeRecord is a record as SaveKnowledge saved it.
	KnowledgeRecord = knowledge.RichObject
	// KnowledgeFile is the record of a workspace file to ingest.
	KnowledgeFile = knowledge.File
)

// The types of a field.
const (
	FieldTypeString   = knowledge.FieldTypeString
	FieldTypeNumber   = knowledge.FieldTypeNumber
	FieldTypeBoolean  = knowledge.FieldTypeBoolean
	FieldTypeDateTime = knowledge.FieldTypeDateTime
)
