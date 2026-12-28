# Verification 2026-12-27 UTC

Go 1.25.5 Linux amd64, SDK 1.1.0. 6 tests: unchanged Storage HTTPS contract + malformed isolation, live topic/auth mapping, actual local TLS MQTT subscribe/uplink callback, SDK health/forms, managed binding — PASS. Build (-buildvcs=false) — PASS. Native binary running /health and /api/v1/form/config PASS; legacy storage configured device pagination PASS. Real TTS cloud credentials, full platform runtime broker, signed installation and hardware not tested.

```text
=== RUN   TestActualStorageHTTPContract
--- PASS: TestActualStorageHTTPContract (0.01s)
=== RUN   TestRejectWrongDeviceMalformedOrErrors
--- PASS: TestRejectWrongDeviceMalformedOrErrors (0.00s)
=== RUN   TestSDKHealthAndForm
--- PASS: TestSDKHealthAndForm (0.00s)
=== RUN   TestLiveTTNUplink
--- PASS: TestLiveTTNUplink (0.08s)
=== RUN   TestTLSMQTTSubscribeAndPublish
--- PASS: TestTLSMQTTSubscribeAndPublish (0.04s)
=== RUN   TestBindingLifecycle
--- PASS: TestBindingLifecycle (0.00s)
PASS
ok  	github.com/ThingsPanel/thingspanel-connector-kit/connectors/ttn	0.445s
BUILD-PASS
```
