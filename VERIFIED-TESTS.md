# Verification record — ttn

Date: 2026-12-27 UTC. Linux amd64, Go 1.25.5; SDK v1.1.0.

- `go test -p 1 -count=1 -v ./...`: PASS (4 tests: official HTTPS wire contract against local TLS fixture, malformed/wrong-device rejection, SDK health and configuration form, managed binding reconciliation).
- `go build -buildvcs=false -p 1 -o /tmp/tp-growth-ttn .`: PASS. VCS stamping disabled only because outer development workspace lacks a valid Git worktree.
- Started compiled binary as local connector, checked GET /health (reported identifier), GET /api/v1/form/config and paginated GET /api/v1/plugin/device/list with explicitly configured synthetic IDs (total 2, page-size 1, code 200): PASS. No external cloud API calls or credentials used.
- Not covered: actual vendor service, physical LoRaWAN devices, MQTT-to-platform runtime telemetry, Docker build, signed catalog installation, actual ThingsPanel UI acceptance. No production/public support claim.

Test output:
```text
=== RUN   TestActualStorageHTTPContract
--- PASS: TestActualStorageHTTPContract (0.04s)
=== RUN   TestRejectWrongDeviceMalformedOrErrors
--- PASS: TestRejectWrongDeviceMalformedOrErrors (0.00s)
=== RUN   TestSDKHealthAndForm
--- PASS: TestSDKHealthAndForm (0.00s)
=== RUN   TestBindingLifecycle
--- PASS: TestBindingLifecycle (0.01s)
PASS
ok  	github.com/ThingsPanel/thingspanel-connector-kit/connectors/ttn	1.426s
```
