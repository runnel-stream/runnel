package python

import (
	"os"
	"reflect"
	"strings"
	"testing"

	"runnel.stream/runnel/internal/pipeline"
)

func TestDescriptorNeeds(t *testing.T) {
	b, err := os.ReadFile("descriptor.json")
	if err != nil {
		t.Fatal(err)
	}
	d, err := pipeline.ParseDescriptor(string(b))
	if err != nil {
		t.Fatal(err)
	}
	if d.Version != "0.1.2" || !d.Network {
		t.Errorf("version %q, network %v", d.Version, d.Network)
	}
	want := []pipeline.Need{
		{Kind: "gcp", Name: "GCS read and write", Optional: true,
			Scopes: []string{"https://www.googleapis.com/auth/devstorage.read_write"}},
		{Kind: "aws", Name: "S3 read and write", Optional: true, Permissions: &pipeline.AWSPermissions{
			Actions:   []string{"s3:GetObject", "s3:PutObject", "s3:ListBucket", "s3:DeleteObject", "s3:AbortMultipartUpload"},
			Resources: []string{"*"}}},
	}
	if !reflect.DeepEqual(d.Needs, want) {
		t.Errorf("needs %+v\nwant  %+v", d.Needs, want)
	}
	// boto3 reads AWS_DEFAULT_REGION only, so the docs must name it.
	for _, s := range []string{"google-cloud-storage", "boto3", "AWS_REGION", "`AWS_DEFAULT_REGION`", "optional: true",
		"whoever writes it can see them", "install only packages you trust", "storage.Client(project=",
		"\"arn:aws:s3:::my-data\"", "\"arn:aws:s3:::my-data/*\""} {
		if !strings.Contains(d.Docs, s) {
			t.Errorf("docs do not mention %q", s)
		}
	}
}
