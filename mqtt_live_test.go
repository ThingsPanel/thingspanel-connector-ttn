package main

import (
	"encoding/json"
	"testing"
)

func TestLiveTTNUplink(t *testing.T) {
	c, e := parseLiveConfig(map[string]any{"mqtt_endpoint": "eu1.cloud.thethings.network:8883", "application_id": "app-a", "tenant_id": "ttn", "api_key": "synthetic", "device_ids": "meter-a"})
	if e != nil {
		t.Fatal(e)
	}
	if c.user != "app-a@ttn" || c.topic("meter-a") != "v3/app-a@ttn/devices/meter-a/up" {
		t.Fatal("bad topic")
	}
	opt, e := liveOptions(c)
	if e != nil || opt.Username != "app-a@ttn" || opt.Password != "synthetic" || opt.TLSConfig.ServerName != "eu1.cloud.thethings.network" {
		t.Fatal("bad mqtt auth")
	}
	var old map[string]json.RawMessage
	if e = json.Unmarshal([]byte(sampleTTN), &old); e != nil {
		t.Fatal(e)
	}
	id, m, e := parseLive(c, c.topic("meter-a"), old["result"])
	if e != nil || id != "meter-a" || m["decoded_temperature"] != json.Number("23.5") {
		t.Fatal(id, m, e)
	}
	if _, _, e = parseLive(c, c.topic("meter-b"), old["result"]); e == nil {
		t.Fatal("unbound ID accepted")
	}
	if len(c.ids) != 1 {
		t.Fatal(c.ids)
	}
}
