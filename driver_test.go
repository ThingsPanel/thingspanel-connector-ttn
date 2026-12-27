package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

const sampleTTN = `{"result":{"end_device_ids":{"device_id":"meter-a","application_ids":{"application_id":"app-a"},"dev_eui":"1122334455667788"},"received_at":"2026-01-02T03:04:05.000Z","uplink_message":{"f_cnt":42,"f_port":0,"frm_payload":"AQI=","decoded_payload":{"active":false,"temperature":23.5,"nested":{"a":1}},"rx_metadata":[{"rssi":-80,"snr":1},{"rssi":-45,"snr":2}]}}}`

func TestActualStorageHTTPContract(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.Path != "/api/v3/as/applications/app-a/devices/meter-a/packages/storage/uplink_message" || r.URL.Query().Get("limit") != "1" || r.URL.Query().Get("order") != "-received_at" || r.Header.Get("Authorization") != "Bearer mock-key" || r.Header.Get("Accept") != "text/event-stream" {
			t.Errorf("bad request %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		fmt.Fprintln(w, sampleTTN)
	}))
	defer srv.Close()
	c, e := config(map[string]any{"base_url": srv.URL, "application_id": "app-a", "api_key": "mock-key", "device_ids": "meter-a"})
	if e != nil {
		t.Fatal(e)
	}
	m, e := collectHTTP(context.Background(), c, srv.Client())
	if e != nil {
		t.Fatal(e)
	}
	x := m["meter-a"]
	if fmt.Sprint(x["decoded_temperature"]) != "23.5" || x["decoded_active"] != false || x["max_rssi_dbm"] != float64(-45) || x["frame_counter"] != uint32(42) || x["f_port"] != uint32(0) || x["decoded_nested"] != nil {
		t.Fatalf("bad telemetry: %+v", x)
	}
}
func TestRejectWrongDeviceMalformedOrErrors(t *testing.T) {
	for _, s := range []string{strings.Replace(sampleTTN, "meter-a", "meter-b", 1), `{"error":{"code":7}}`, sampleTTN + ` {}`, strings.Replace(sampleTTN, "AQI=", "!!!", 1)} {
		if _, e := parseStream(strings.NewReader(s), "app-a", "meter-a"); e == nil {
			t.Fatal("expected rejection")
		}
	}
	m, e := parseStream(strings.NewReader("\n"), "app-a", "meter-a")
	if e != nil || m != nil {
		t.Fatal("empty response should mean no data")
	}
}
