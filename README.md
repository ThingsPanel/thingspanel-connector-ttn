# ThingsPanel The Things Stack / TTN Storage Integration connector (preview)
Apache-2.0 source; read-only server-to-server HTTPS retrieval of latest *stored* LoRaWAN uplink for explicitly configured device IDs. Requires enabled and accessible TTS v3 Storage Integration and API key with application traffic read (`RIGHT_APPLICATION_TRAFFIC_READ`). Not the TTS live MQTT integration; no gateway-side LoRaWAN network stack, registry discovery, downlinks or full history ingestion.

## Configure
- `source_id`: immutable access-point namespace; `base_url`: approved HTTPS origin, e.g. the regional API service root; `application_id` and `api_key`: authorized application and traffic-read credential, `device_ids`: comma-delimited configured end-device identifiers (max 32).
- Connector shows configured IDs in device selection, not an authoritative registry; choose the correct device/template. Bound devices are polled separately every 60 seconds (best effort), request timeout 15s, no redirects and certificate validation enabled.
- Poll GET `/api/v3/as/applications/{application-id}/devices/{device-id}/packages/storage/uplink_message`, `limit=1`, `order=-received_at`, `Accept: text/event-stream`, bearer token, documented NDJSON `result` format. A newer uplink produces `source_received_at`, optional frame counter / port / base64 / EUI / best RSSI/SNR and scalar `decoded_<key>` values. Nested decoded data, nulls, unsafe names are omitted. `source_received_at` is upstream reception time, not historical ThingsPanel storage time. No data does not imply offline; historical values never assert live online status. In-memory timestamp suppression prevents repeat unchanged samples during a run; restart/rebinding may replay the last stored observation. More than one uplink between polls may be skipped by design.

```sh
go test -v ./...
go build -o /tmp/ttn .
CONNECTOR_SERVICE_IDENTIFIER=ttn CONNECTOR_INSTANCE_ID=local CONNECTOR_LISTEN_ADDR=127.0.0.1:9001 /tmp/ttn
curl http://127.0.0.1:9001/health
curl 'http://127.0.0.1:9001/api/v1/form/config?form_type=SVCR'
```
A local TLS fixture in `driver_test.go` checks request path, authentication, latest-event field mapping, format errors and device isolation; test code explicitly injects its ephemeral root through test server's trusted client. `runtime_test.go` checks binding lifecycle. After image build and catalog signing, verify acceptance against a real TTS app using a new uplink and correct target platform/template. This preview is not real TTN cloud or production acceptance.

References: [TTS storage retrieval](https://www.thethingsindustries.com/docs/integrations/storage/retrieve/), [API reference](https://www.thethingsindustries.com/docs/reference/api/storage_integration/), [TTS data formats](https://www.thethingsindustries.com/docs/integrations/data-formats/). Runtime scaffolding adapted from ThingsPanel Connector Kit; dependencies retain their licenses.

## v0.2.0 live MQTT mode (extension)
Keep existing access points unchanged: empty transport continues HTTP Storage behavior. Choose transport=mqtt for live upstream events, set mqtt_endpoint=regional TLS hostname:8883, application_id, tenant_id (usually ttn, blank for TTS Open Source), traffic-read API key and explicit device_ids. The MQTT user/topic include application@tenant when needed; exact upstream topic is v3/app[@tenant]/devices/device-id/up. Server certificate verification and TLS 1.2+ required; optional supplemental CA. No downlink, wildcard subscribe, joins, retained samples, or cloud registry operations. Live callbacks are best-effort; TTS MQTT QoS0 and no offline durable queue/checkpoint means disconnects can miss messages; use Storage mode if acceptable for latest available snapshot. Bound IDs only are emitted; received_at deduplication in memory suppresses repeat or non-increasing timestamps. No authorization inferred merely because an ID is present.

Reference: https://www.thethingsindustries.com/docs/integrations/other-integrations/mqtt/ and https://www.thethingsindustries.com/docs/integrations/data-formats/ .
