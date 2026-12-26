package kind

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	utilyaml "k8s.io/apimachinery/pkg/util/yaml"

	"runnel.stream/runnel/internal/names"
)

// OverlayDir is the kustomize overlay `make kind-up` applies, relative to
// the module root.
var OverlayDir = filepath.Join("test", "kind", "overlay")

// storageName names the ConfigMap and the Secret holding the coordinator's
// object store settings (see deploy/base/kustomization.yaml).
var storageName = names.Product + "-storage"

// Render runs `kubectl kustomize dir`, a client-side command, and decodes
// its output. kubectl gets an empty home and a kubeconfig path that does
// not exist, so nothing could reach a cluster even by accident.
func Render(dir string) ([]*unstructured.Unstructured, error) {
	kubectl, err := exec.LookPath("kubectl")
	if err != nil {
		return nil, fmt.Errorf("kubectl is required to render %s: %w", dir, err)
	}
	home, err := os.MkdirTemp("", names.Product+"-kustomize-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(home)
	cmd := exec.Command(kubectl, "kustomize", dir)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + home, "KUBECONFIG=" + filepath.Join(home, "none")}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if err != nil {
		return nil, fmt.Errorf("kubectl kustomize %s: %w: %s", dir, err, stderr.String())
	}
	var objs []*unstructured.Unstructured
	dec := utilyaml.NewYAMLOrJSONDecoder(bytes.NewReader(out), 4096)
	for {
		var m map[string]any
		err := dec.Decode(&m)
		if errors.Is(err, io.EOF) {
			return objs, nil
		}
		if err != nil {
			return nil, fmt.Errorf("decoding kubectl kustomize %s: %w", dir, err)
		}
		if m != nil {
			objs = append(objs, &unstructured.Unstructured{Object: m})
		}
	}
}

// The OTLP receiver the overlay deploys (overlay/otlpsink.yaml): the
// Deployment and Service OTLPSinkName in OTLPSinkNamespace, whose URL the
// coordinator and the operator have as OTEL_EXPORTER_OTLP_ENDPOINT.
var (
	OTLPSinkNamespace = names.Product + "-otel"
	OTLPSinkName      = "otlpsink"
	OTLPSinkURL       = "http://" + OTLPSinkName + "." + OTLPSinkNamespace + ".svc:4318"
)

// find returns the object of kind and name in the system namespace, or nil.
func find(objs []*unstructured.Unstructured, kind, name string) *unstructured.Unstructured {
	return findIn(objs, names.SystemNamespace, kind, name)
}

// findIn returns the object of kind and name in namespace ns, or nil.
func findIn(objs []*unstructured.Unstructured, ns, kind, name string) *unstructured.Unstructured {
	for _, o := range objs {
		if o.GetKind() == kind && o.GetName() == name && o.GetNamespace() == ns {
			return o
		}
	}
	return nil
}

// DevStorage is the dev object store as the rendered manifests configure
// it: the bucket, region and credentials the coordinator uses.
type DevStorage struct {
	Bucket, Region, AccessKey, SecretKey string
}

// DevStorageOf reads the storage ConfigMap and Secret from objs.
func DevStorageOf(objs []*unstructured.Unstructured) (DevStorage, error) {
	cm := find(objs, "ConfigMap", storageName)
	sec := find(objs, "Secret", storageName)
	if cm == nil || sec == nil {
		return DevStorage{}, fmt.Errorf("no ConfigMap and Secret %s/%s in the manifests", names.SystemNamespace, storageName)
	}
	var d DevStorage
	var err error
	value := func(o *unstructured.Unstructured, key string) string {
		if err != nil {
			return ""
		}
		var v string
		v, err = secretOrConfigValue(o, key)
		return v
	}
	d.Bucket = value(cm, "bucket")
	d.Region = value(cm, "region")
	d.AccessKey = value(sec, "accessKeyID")
	d.SecretKey = value(sec, "secretAccessKey")
	return d, err
}

// secretOrConfigValue is key from o's data (base64 in a Secret) or, for a
// Secret, from its stringData.
func secretOrConfigValue(o *unstructured.Unstructured, key string) (string, error) {
	if v, ok, _ := unstructured.NestedString(o.Object, "stringData", key); ok && o.GetKind() == "Secret" {
		return v, nil
	}
	v, ok, _ := unstructured.NestedString(o.Object, "data", key)
	if !ok || v == "" {
		return "", fmt.Errorf("%s %s has no %q", o.GetKind(), o.GetName(), key)
	}
	if o.GetKind() != "Secret" {
		return v, nil
	}
	b, err := base64.StdEncoding.DecodeString(v)
	if err != nil {
		return "", fmt.Errorf("%s %s: %q: %w", o.GetKind(), o.GetName(), key, err)
	}
	return string(b), nil
}
