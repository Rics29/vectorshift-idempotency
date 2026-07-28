# Idempotency Middleware

Small Go library (stdlib only) that wraps HTTP handlers so retried `POST` requests with the same `Idempotency-Key` do not execute twice.

## Run the example

```bash
go run ./example
```

In another terminal:

```bash
curl -s -X POST localhost:8080/payments \
  -H 'Idempotency-Key: demo-1' \
  -d '{"amount":100}'

curl -s -X POST localhost:8080/payments \
  -H 'Idempotency-Key: demo-1' \
  -d '{"amount":100}'
```

The second response is replayed (`X-Idempotent-Replayed: true`) and the handler runs only once.

## Test

```bash
go test -race ./...
```

## Submit

```bash
git bundle create submission.bundle --all
git clone submission.bundle /tmp/check
```
