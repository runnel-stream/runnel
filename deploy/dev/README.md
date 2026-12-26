`deploy/dev` is the base plus a single MinIO with fixed, published credentials and no persistence, for local clusters. It is not for production.

```sh
kubectl apply -k deploy/dev
```

Everything the base does applies here; `deploy/README.md` describes it: two coordinator replicas, TLS on by default with the operator as the certificate authority, and the NetworkPolicies of `runnel-system`. In particular, a Run starts only in an enrolled namespace:

```sh
kubectl apply -n <namespace> -k deploy/project
kubectl label namespace <namespace> runnel.stream/environment=enabled
```

The MinIO's credentials are public (`storage.yaml`). The NetworkPolicy `minio` (`networkpolicy.yaml`) lets only the coordinator reach it, on port 9000, and the base's `default-deny-ingress` shuts out every other pod. That holds only on a CNI that enforces NetworkPolicy: on one that does not, every pod in the cluster can reach the MinIO and, with the public credentials, read and write the object store directly, bypassing the coordinator and its isolation. Never use it outside a test cluster.
