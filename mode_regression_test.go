package main

import (
	"context"
	"testing"
)

func TestTransportCompatibility(t *testing.T) {
	storage := map[string]any{"base_url": "https://example.invalid", "application_id": "app-a", "api_key": "synthetic", "device_ids": "meter-a", "source_id": "s", "remote_id": "meter-a", "_tp_scope": "tenant-a"}
	live := clone(storage)
	live["transport"] = "mqtt"
	live["mqtt_endpoint"] = "example.invalid:8883"
	d, e := Discover(context.Background(), storage)
	if e != nil || len(d) != 1 || d[0].ID != "meter-a" {
		t.Fatalf("legacy discover %+v %v", d, e)
	}
	explicit := clone(storage)
	explicit["transport"] = "storage"
	d, e = Discover(context.Background(), explicit)
	if e != nil || len(d) != 1 {
		t.Fatalf("explicit discover %+v %v", d, e)
	}
	d, e = Discover(context.Background(), live)
	if e != nil || len(d) != 1 || d[0].ID != "meter-a" {
		t.Fatalf("mqtt discover %+v %v", d, e)
	}
	all := map[string]map[string]any{"storage": storage, "live": live}
	g, _ := groupSources(all)
	if len(g) != 1 {
		t.Fatalf("storage groups: %v", g)
	}
	for _, ids := range g {
		if len(ids) != 1 || ids[0] != "storage" {
			t.Fatal(ids)
		}
	}
	lg, _ := liveGroups(all)
	if len(lg) != 1 {
		t.Fatalf("MQTT groups: %v", lg)
	}
	for _, ids := range lg {
		if len(ids) != 1 || ids[0] != "live" {
			t.Fatal(ids)
		}
	}
	other := clone(live)
	other["_tp_scope"] = "tenant-b"
	lg, _ = liveGroups(map[string]map[string]any{"a": live, "b": other})
	if len(lg) != 2 {
		t.Fatal("tenant scope grouping collision")
	}
	invalid := clone(storage)
	invalid["transport"] = "typo"
	if _, e = Discover(context.Background(), invalid); e == nil {
		t.Fatal("invalid transport accepted")
	}
	if _, e = Collect(context.Background(), live); e == nil {
		t.Fatal("MQTT config accepted as storage")
	}
}
