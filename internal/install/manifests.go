package install

import "embed"

// manifests holds the objects Install applies, rendered from deploy/ by
// `make install-manifests` (package manifestgen): base.yaml (deploy/base),
// dev-minio.yaml (what deploy/dev adds) and gcs.yaml (the coordinator
// Deployment as deploy/gcs patches it). `make manifests-check` fails when
// they are stale.
//
//go:embed manifests/*.yaml
var manifests embed.FS
