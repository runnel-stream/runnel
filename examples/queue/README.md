# Queue example

`queue.yaml` runs `pipeline.yaml` once per line of `items.jsonl`, two at
a time ([`docs/guide/queues.md`](../../docs/guide/queues.md)). In an
enrolled namespace, with a port forward
to the coordinator and its `ca.crt` (`deploy/README.md`, "Read streams"):

```sh
kubectl apply -n team-a -f examples/queue/pipeline.yaml -f examples/queue/queue.yaml
kubectl -n team-a create serviceaccount queue-user
kubectl -n team-a create rolebinding queue-user --clusterrole=runnel-queue-admin --serviceaccount=team-a:queue-user
runnel queue push fetch -f examples/queue/items.jsonl --key-field url --wait \
  --namespace team-a --coordinator https://localhost:8045 --ca-file ca.crt \
  --server-name runnel-coordinator.runnel-system.svc \
  --kubeconfig ~/.kube/config --context YOUR_CONTEXT --service-account queue-user
kubectl get mq -n team-a -w     # in another terminal: WAITING, RUNNING, DONE
```

The push prints `pushed 5: 5 created, …`; when the queue is idle, the
report counts 5 done and the tool exits 0. Pushed again, the file answers
`5 already there` and starts nothing.

`test/kind` (`TestQueueDrains/example`) applies these files as written and
pushes `items.jsonl` keyed by `url`, as `--key-field url` does: each item
runs once, at most two at a time, and the second push starts nothing.
