# Run in a container

```sh
docker run --rm -v "$PWD:/data" ghcr.io/andrey-usa/compara compare old.csv new.csv -k id
```

The image holds compara and nothing else, for x86-64 and Arm64. It works in `/data`, and doesn't run as root. To have it write a report into your folder, add `--user "$(id -u):$(id -g)"` after `--rm`.

## Limits

compara keeps to the container's limits by itself. It uses as many threads as the container may, and stays below its memory limit. If a comparison doesn't fit, you get an error that says how much it needs. The container isn't killed.

## As a Kubernetes Job

This one compares two files in S3 and writes a summary next to them:

```yaml
apiVersion: batch/v1
kind: Job
metadata: {name: orders-diff}
spec:
  backoffLimit: 0
  template:
    spec:
      serviceAccountName: lake-reader  # its role may read the bucket
      restartPolicy: Never
      containers:
        - name: compara
          image: ghcr.io/andrey-usa/compara:latest
          args:
            - compare
            - s3://lake/orders/v1.parquet
            - s3://lake/orders/v2.parquet
            - --key=order_id
            - --json=s3://lake/reports/summary.json
            - --exit-zero
          resources:
            limits: {memory: 2Gi, cpu: "4"}
          securityContext:
            readOnlyRootFilesystem: true
            runAsNonRoot: true
          volumeMounts: [{name: tmp, mountPath: /tmp}]
      volumes: [{name: tmp, emptyDir: {}}]
```

- `--exit-zero` lets the Job succeed when the tables differ. Leave it out if a difference should make it fail.
- The volume at `/tmp` is for temporary files. compara needs it for files that aren't Parquet, because the rest of the file system is read-only here.
