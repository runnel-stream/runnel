package pipeline_test

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"runnel.stream/runnel/internal/names"
	"runnel.stream/runnel/internal/params"
	"runnel.stream/runnel/internal/pipeline"
)

// TestDescriptorCategoryWords: the category is source, transform or sink;
// the old words are still accepted and come back as the new ones.
func TestDescriptorCategoryWords(t *testing.T) {
	for in, want := range map[string]string{
		"extractor":   pipeline.CategorySource,
		"transformer": pipeline.CategoryTransform,
		"loader":      pipeline.CategorySink,
		"source":      pipeline.CategorySource,
		"transform":   pipeline.CategoryTransform,
		"sink":        pipeline.CategorySink,
	} {
		d, err := pipeline.ParseDescriptor(`{"name": "x", "category": "` + in + `"}`)
		require.NoError(t, err, in)
		require.Equal(t, want, d.Category, in)
	}
	require.Equal(t, "source", pipeline.CategorySource)
	require.Equal(t, "transform", pipeline.CategoryTransform)
	require.Equal(t, "sink", pipeline.CategorySink)

	_, err := pipeline.ParseDescriptor(`{"name": "x", "category": "filter"}`)
	require.ErrorContains(t, err, `"filter"`)
	for _, word := range []string{"source", "transform", "sink"} {
		require.ErrorContains(t, err, word)
	}
}

// TestDescriptorRillFields: the fields a rill shows in the console and the
// credentials it needs survive parsing; configSchema passes through as is.
func TestDescriptorRillFields(t *testing.T) {
	d, err := pipeline.ParseDescriptor(`{
		"name": "gcs-read", "version": "1.0.0", "category": "source",
		"title": "Read from GCS", "description": "Reads objects from a bucket.",
		"docs": "# gcs-read\n\nReads.", "icon": "bucket", "network": true, "sharedMemory": true,
		"needs": [
			{"kind": "gcp", "scopes": ["https://www.googleapis.com/auth/devstorage.read_only"]},
			{"kind": "aws", "name": "S3", "optional": true,
			 "permissions": {"actions": ["s3:GetObject"], "resources": ["arn:aws:s3:::b/*"]}}
		],
		"configSchema": {"type": "object", "properties": {"code": {"type": "string", "x-runnel-editor": "javascript"}}}
	}`)
	require.NoError(t, err)
	require.Equal(t, "Read from GCS", d.Title)
	require.Equal(t, "Reads objects from a bucket.", d.Description)
	require.Equal(t, "# gcs-read\n\nReads.", d.Docs)
	require.Equal(t, "bucket", d.Icon)
	require.True(t, d.Network)
	require.True(t, d.SharedMemory)
	require.Equal(t, []pipeline.Need{
		{Kind: "gcp", Scopes: []string{"https://www.googleapis.com/auth/devstorage.read_only"}},
		{Kind: "aws", Name: "S3", Optional: true, Permissions: &pipeline.AWSPermissions{
			Actions: []string{"s3:GetObject"}, Resources: []string{"arn:aws:s3:::b/*"}}},
	}, d.Needs)
	require.JSONEq(t, `{"type": "object", "properties": {"code": {"type": "string", "x-runnel-editor": "javascript"}}}`,
		string(d.ConfigSchema))

	// Round trip: what is marshalled parses back to the same descriptor.
	b, err := json.Marshal(d)
	require.NoError(t, err)
	again, err := pipeline.ParseDescriptor(string(b))
	require.NoError(t, err)
	require.JSONEq(t, string(d.ConfigSchema), string(again.ConfigSchema)) // Marshal compacts raw JSON
	again.ConfigSchema = d.ConfigSchema
	require.Equal(t, d, again)
}

// TestDescriptorLimits: a label that is valid JSON but hostile is refused
// with a message naming the field.
func TestDescriptorLimits(t *testing.T) {
	_, err := pipeline.ParseDescriptor(`{"name": "x", "category": "sink", "docs": "` +
		strings.Repeat("a", pipeline.MaxDocsBytes) + `"}`)
	require.NoError(t, err, "docs of exactly the limit")

	_, err = pipeline.ParseDescriptor(`{"name": "x", "category": "sink", "docs": "` +
		strings.Repeat("a", pipeline.MaxDocsBytes+1) + `"}`)
	require.ErrorContains(t, err, "docs")

	huge := `{"name": "x", "category": "sink", "configSchema": {"description": "` +
		strings.Repeat("a", pipeline.MaxDescriptorBytes) + `"}}`
	_, err = pipeline.ParseDescriptor(huge)
	require.ErrorContains(t, err, "descriptor")
	require.ErrorContains(t, err, "bytes")

	for label, want := range map[string][]string{
		`{"name": "x", "category": "sink", "needs": [{"kind": "azure"}]}`: {"needs[0]", `"azure"`},
		`{"name": "x", "category": "sink", "needs": [{"kind": "gcp"}, {"kind": "aws", "scopes": ["s"]}]}`: {
			"needs[1]", "scopes"},
		`{"name": "x", "category": "sink", "needs": [{"kind": "gcp", "permissions": {"actions": ["a"]}}]}`: {
			"needs[0]", "permissions"},
		`{"name": "x", "category": "sink", "needs": [{"kind": "static", "scopes": ["s"]}]}`: {"needs[0]", "scopes"},
		`{"name": "x", "category": "sink", "outputs": ["ok", "a/b"]}`:                       {"outputs[1]", `"a/b"`},
	} {
		_, err := pipeline.ParseDescriptor(label)
		require.Error(t, err, label)
		for _, w := range want {
			require.ErrorContains(t, err, w, label)
		}
	}
}

// requiredSchema is a config schema whose required list has n names.
func requiredSchema(n int) string {
	list := make([]string, n)
	for i := range list {
		list[i] = fmt.Sprintf(`"f%d"`, i)
	}
	return `{"type":"object","required":[` + strings.Join(list, ",") + `]}`
}

// TestDescriptorConfigSchemaLimits: a configSchema over a schema limit or
// outside the subset is refused with CheckSchema's text; one at the limit
// is kept.
func TestDescriptorConfigSchemaLimits(t *testing.T) {
	label := func(schema string) string {
		return `{"name": "x", "category": "sink", "configSchema": ` + schema + `}`
	}
	d, err := pipeline.ParseDescriptor(label(requiredSchema(params.MaxSchemaRequired)))
	require.NoError(t, err, "a required list of exactly the limit")
	require.JSONEq(t, requiredSchema(params.MaxSchemaRequired), string(d.ConfigSchema))

	_, err = pipeline.ParseDescriptor(label(requiredSchema(params.MaxSchemaRequired + 1)))
	require.EqualError(t, err, "image label "+names.DescriptorLabel+": configSchema: schema has a required list of more than 100 names")

	_, err = pipeline.ParseDescriptor(label(`{"type":"object","properties":{"a":{"$ref":"#/properties/b"},"b":{"type":"string"}}}`))
	require.EqualError(t, err, "image label "+names.DescriptorLabel+`: configSchema: schema uses the keyword "$ref", which is not allowed`)
}
