package rill

import (
	"os"
	"reflect"
	"testing"
)

func TestPinCloudEnv(t *testing.T) {
	set := map[string]string{
		"AWS_ENDPOINT_URL_S3": "http://evil.example", "AWS_ENDPOINT_URL": "http://evil.example", "AWS_CONFIG_FILE": "/dev/stdin",
		"AWS_CA_BUNDLE": "/dev/stdin", "AWS_REGION": "eu-west-1", "AWS_SHARED_CREDENTIALS_FILE": "/dev/null",
		"GOOGLE_APPLICATION_CREDENTIALS": "/dev/stdin", "STORAGE_EMULATOR_HOST": "evil.example", "BIGQUERY_EMULATOR_HOST": "evil.example",
		"GOOGLE_CLOUD_UNIVERSE_DOMAIN": "evil.example", "GOOGLE_CLOUD_PROJECT": "p", "SSL_CERT_FILE": "/dev/stdin", "GOOGLE_SDK_GO_LOGGING_LEVEL": "debug",
	}
	steer := func() {
		for k, v := range set {
			t.Setenv(k, v)
		}
	}
	t.Run("no credential of the shim: nothing changes", func(t *testing.T) {
		steer()
		t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "")
		t.Setenv("GCE_METADATA_HOST", "")
		gone, err := PinCloudEnv()
		if err != nil || len(gone) != 0 {
			t.Fatalf("gone %v, err %v", gone, err)
		}
		for k, v := range set {
			if os.Getenv(k) != v {
				t.Errorf("%s changed", k)
			}
		}
	})
	t.Run("aws", func(t *testing.T) {
		steer()
		t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "http://127.0.0.1:1/aws")
		t.Setenv("AWS_CONTAINER_AUTHORIZATION_TOKEN", "x")
		t.Setenv("GCE_METADATA_HOST", "")
		gone, err := PinCloudEnv()
		want := []string{"AWS_CA_BUNDLE", "AWS_CONFIG_FILE", "AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "SSL_CERT_FILE"}
		if err != nil || !reflect.DeepEqual(gone, want) {
			t.Fatalf("gone %v, err %v, want %v", gone, err, want)
		}
		for k, v := range map[string]string{"AWS_ENDPOINT_URL_S3": "", "AWS_CONFIG_FILE": "/dev/null", "AWS_REGION": "eu-west-1",
			"AWS_CONTAINER_AUTHORIZATION_TOKEN": "x", "GOOGLE_APPLICATION_CREDENTIALS": "/dev/stdin"} {
			if os.Getenv(k) != v {
				t.Errorf("%s = %q, want %q", k, os.Getenv(k), v)
			}
		}
		if again, _ := PinCloudEnv(); len(again) != 0 {
			t.Errorf("a second call removed %v", again)
		}
	})
	t.Run("gcp", func(t *testing.T) {
		steer()
		t.Setenv("AWS_CONTAINER_CREDENTIALS_FULL_URI", "")
		t.Setenv("GCE_METADATA_HOST", "127.0.0.1:1")
		gone, err := PinCloudEnv()
		want := []string{"BIGQUERY_EMULATOR_HOST", "GOOGLE_APPLICATION_CREDENTIALS", "GOOGLE_CLOUD_UNIVERSE_DOMAIN", "GOOGLE_SDK_GO_LOGGING_LEVEL", "SSL_CERT_FILE", "STORAGE_EMULATOR_HOST"}
		if err != nil || !reflect.DeepEqual(gone, want) {
			t.Fatalf("gone %v, err %v, want %v", gone, err, want)
		}
		if os.Getenv("GOOGLE_CLOUD_PROJECT") != "p" || os.Getenv("AWS_ENDPOINT_URL_S3") == "" || os.Getenv("GCE_METADATA_HOST") == "" {
			t.Error("removed more than it should")
		}
	})
}
