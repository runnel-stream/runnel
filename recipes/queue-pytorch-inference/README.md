# Queue of PyTorch inference jobs
Scores files of rows with a PyTorch model, one Run per queue item, four at a time.

`read` (gcs-read) → `score` (pytorch) → `write` (gcs-write). Each item of
the Queue names one object of `gs://my-data/in/`; its Run writes the scored
rows to the same name under `out/`.

## Objects

- Pipeline `queue-pytorch-inference`, with the param `object`.
- Queue `inference`: four Runs at a time, three attempts per item.

## Credentials to ask the user for

| Name | Kind | Rights |
|---|---|---|
| `ml-data` | gcp | a service account that may read and write the bucket's objects |

## What the user puts in the bucket

`gs://my-data/models/scorer/` holds `main.py` and the weights, such as:

```python
import json, sys, torch
model = torch.nn.Linear(10, 1).eval()
model.load_state_dict(torch.load("model.pt", map_location="cpu"))
with torch.inference_mode():
    for line in sys.stdin:
        row = json.loads(line)
        row["score"] = model(torch.tensor([row["features"]])).item()
        sys.stdout.write(json.dumps(row) + "\n")
```

## What to change

- The bucket, in all three nodes, and the folders `in/`, `out/` and
  `models/scorer/`. For S3 use `s3-read`, `s3-write`, an `s3://` package
  with `region`, and an `aws` credential.
- `score`: `resources`; `packages` for what the program imports beyond
  PyTorch. For a GPU add `nodeClass` (see `list_node_classes`) and the
  limit `nvidia.com/gpu: 1`, and load the model with `map_location="cuda"`.
- Queue: `maxConcurrent`, `itemTimeout`.

## Run it

`apply_pipeline`, `apply_queue`, then `push_items` to the queue
`inference` with one item per file, such as
`{"key": "batch-0001", "params": {"object": "batch-0001.ndjson"}}`. Try one
item first: `list_runs` shows its Run, and the guide `gpu-runs` says how to
read a GPU Run.

## Limits

- An item whose Run fails is tried again, three times in all. The output
  object appears only when a Run succeeded, and replaces an older one.
- The first Run on a machine pulls a large image, which can take minutes.
- An item's key is its identity: pushing a key again while its item is
  kept queues nothing new.

## Tested

**Not run end to end yet.** A test checks the Pipeline against the config
schemas of its rills, which finds a wrong field or value. The `pytorch` rill
was run on a GPU with another program, and the GCS rills on their own.
