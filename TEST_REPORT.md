# Local verification, 2026-12-28

- Go 1.24.5; SDK v1.1.0.
- go test ./... PASS (parser, embedded loopback broker; binding and telemetry; unsubscribe/delete; unauthorized prefix rejected).
- go test -race ./... PASS, including SDK HTTP health and config form.
- go vet ./... PASS; go mod verify PASS.
- linux/amd64 binary built and observed under /tmp; linux/arm64 cross-build passed.
- Docker daemon unavailable: Dockerfile prepared, actual registry digest not yet verified.
- No physical sensors, real ThingsPanel v1.4.10 or production tests performed. Labels and source are limited preview.

Binary SHA256:
```
367d6d0ab2b1f85aaf97b912b73516b475454878b1f5787e57651b6f62d6c0a7  mqtt-homie-amd64
bbe4af493b5df2b5c7758585d540474c93bef9fa315226fa4ccf3502d3f8ee33  mqtt-homie-arm64
```
