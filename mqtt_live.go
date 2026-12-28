package main

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"net"
	"strings"
	"time"
)

type liveConfig struct {
	endpoint, app, user, key string
	ids                      []string
	tls                      *tls.Config
}

func parseLiveConfig(cfg map[string]any) (liveConfig, error) {
	var c liveConfig
	c.endpoint = value(cfg, "mqtt_endpoint")
	host, port, e := net.SplitHostPort(c.endpoint)
	if e != nil || host == "" || port != "8883" {
		return c, errors.New("MQTT endpoint must be explicit hostname:8883")
	}
	c.app = value(cfg, "application_id")
	tenant := value(cfg, "tenant_id")
	c.key = value(cfg, "api_key")
	if !ttsID.MatchString(c.app) || c.key == "" || strings.ContainsAny(c.key, "\r\n") || tenant != "" && !ttsID.MatchString(tenant) {
		return c, errors.New("invalid application, tenant, or API key")
	}
	c.user = c.app
	if tenant != "" {
		c.user += "@" + tenant
	}
	seen := map[string]bool{}
	for _, id := range strings.Split(value(cfg, "device_ids"), ",") {
		id = strings.TrimSpace(id)
		if !ttsID.MatchString(id) || seen[id] {
			return c, errors.New("invalid or duplicate device_id")
		}
		seen[id] = true
		c.ids = append(c.ids, id)
	}
	if len(c.ids) > 32 {
		return c, errors.New("at most 32 devices")
	}
	roots, e := x509.SystemCertPool()
	if roots == nil || e != nil {
		roots = x509.NewCertPool()
	}
	if pem := value(cfg, "ca_pem"); pem != "" && !roots.AppendCertsFromPEM([]byte(pem)) {
		return c, errors.New("invalid trust root")
	}
	c.tls = &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host, RootCAs: roots}
	return c, nil
}
func (c liveConfig) topic(id string) string { return "v3/" + c.user + "/devices/" + id + "/up" }
func liveID(c liveConfig, topic string) string {
	for _, id := range c.ids {
		if topic == c.topic(id) {
			return id
		}
	}
	return ""
}
func parseLive(c liveConfig, topic string, b []byte) (string, map[string]any, error) {
	id := liveID(c, topic)
	if id == "" || len(b) > streamLimit {
		return "", nil, errors.New("wrong topic or excessive payload")
	}
	var raw map[string]json.RawMessage
	if e := json.Unmarshal(b, &raw); e != nil || raw == nil {
		return "", nil, errors.New("invalid MQTT uplink JSON")
	}
	var ids struct {
		Device      string `json:"device_id"`
		Application struct {
			ID string `json:"application_id"`
		} `json:"application_ids"`
	}
	if json.Unmarshal(raw["end_device_ids"], &ids) != nil || ids.Device != id || ids.Application.ID != c.app {
		return "", nil, errors.New("mismatching device/application identity")
	}
	wrapper, e := json.Marshal(map[string]json.RawMessage{"result": b})
	if e != nil {
		return "", nil, errors.New("invalid uplink")
	}
	d, e := parseStream(strings.NewReader(string(wrapper)), c.app, id)
	return id, d, e
}
func liveOptions(c liveConfig) (*mqtt.ClientOptions, error) {
	id := make([]byte, 12)
	if _, e := rand.Read(id); e != nil {
		return nil, e
	}
	return mqtt.NewClientOptions().AddBroker("ssl://" + c.endpoint).SetTLSConfig(c.tls).SetClientID("tp-" + hex.EncodeToString(id)).SetUsername(c.user).SetPassword(c.key).SetProtocolVersion(4).SetCleanSession(true).SetAutoReconnect(false).SetConnectTimeout(10 * time.Second), nil
}
func runMQTT(ctx context.Context, cfg map[string]any, emit func(string, map[string]any)) error {
	c, e := parseLiveConfig(cfg)
	if e != nil {
		return e
	}
	opts, e := liveOptions(c)
	if e != nil {
		return e
	}
	return streamMQTT(ctx, c, opts, emit)
}
func streamMQTT(ctx context.Context, c liveConfig, opts *mqtt.ClientOptions, emit func(string, map[string]any)) error {
	lost := make(chan struct{}, 1)
	opts.SetConnectionLostHandler(func(mqtt.Client, error) {
		select {
		case lost <- struct{}{}:
		default:
		}
	})
	m := mqtt.NewClient(opts)
	t := m.Connect()
	if !t.WaitTimeout(12*time.Second) || t.Error() != nil {
		return errors.New("TTS MQTT connect failed")
	}
	defer m.Disconnect(250)
	topics := map[string]byte{}
	for _, id := range c.ids {
		topics[c.topic(id)] = 0
	}
	t = m.SubscribeMultiple(topics, func(_ mqtt.Client, msg mqtt.Message) {
		if ctx.Err() != nil || msg.Retained() {
			return
		}
		id, d, e := parseLive(c, msg.Topic(), msg.Payload())
		if e == nil && ctx.Err() == nil {
			emit(id, d)
		}
	})
	if !t.WaitTimeout(10*time.Second) || t.Error() != nil {
		return errors.New("TTS MQTT subscribe failed")
	}
	if sub, ok := t.(*mqtt.SubscribeToken); ok {
		for topic := range topics {
			if granted, exists := sub.Result()[topic]; !exists || granted != 0 {
				return errors.New("TTS MQTT subscription not granted")
			}
		}
	} else {
		return errors.New("TTS MQTT subscription not confirmed")
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-lost:
		return errors.New("TTS MQTT disconnected")
	}
}
func liveGroups(all map[string]map[string]any) (map[string][]string, map[string]map[string]any) {
	groups := map[string][]string{}
	sources := map[string]map[string]any{}
	for id, cfg := range all {
		if value(cfg, "transport") != "mqtt" {
			continue
		}
		remote := value(cfg, "remote_id")
		found := false
		for _, s := range strings.Split(value(cfg, "device_ids"), ",") {
			if s == remote || strings.TrimSpace(s) == remote {
				found = true
				break
			}
		}
		if remote == "" || !found {
			continue
		}
		source := clone(cfg)
		delete(source, "device_number")
		delete(source, "remote_id")
		delete(source, "_tp_password")
		key := marshal(source)
		delete(source, "_tp_scope")
		groups[key] = append(groups[key], id)
		sources[key] = source
	}
	return groups, sources
}
func (h *handler) runLiveWorkers(ctx context.Context) {
	type worker struct{ cancel context.CancelFunc }
	workers := map[string]worker{}
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	defer func() {
		for _, w := range workers {
			w.cancel()
		}
	}()
	for {
		all, _ := h.snapshot()
		g, sources := liveGroups(all)
		for k, w := range workers {
			if _, ok := g[k]; !ok {
				w.cancel()
				delete(workers, k)
			}
		}
		for k, cfg := range sources {
			if _, ok := workers[k]; ok {
				continue
			}
			run, cancel := context.WithCancel(ctx)
			workers[k] = worker{cancel}
			go func(k string, cfg map[string]any) {
				for run.Err() == nil {
					_ = runMQTT(run, cfg, func(remote string, d map[string]any) {
						if run.Err() == nil {
							h.deliverLive(k, remote, d)
						}
					})
					select {
					case <-run.Done():
						return
					case <-time.After(5 * time.Second):
					}
				}
			}(k, cfg)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
func (h *handler) deliverLive(key, remote string, d map[string]any) {
	if h.info.MQTTBroker == "" {
		return
	}
	payload, e := json.Marshal(d)
	if e != nil {
		return
	}
	ts, e := time.Parse(time.RFC3339Nano, value(d, "source_received_at"))
	if e != nil {
		return
	}
	cfgs, toks := h.snapshot()
	groups, _ := liveGroups(cfgs)
	for _, id := range groups[key] {
		if value(cfgs[id], "remote_id") != remote {
			continue
		}
		c := h.mqttClient(id, toks[id])
		if c == nil {
			continue
		}
		h.mu.Lock()
		if !sameConfig(h.bound[id], cfgs[id]) || h.tokens[id] != toks[id] || h.clients[id] != c || !ts.After(h.lastPublished[id]) {
			h.mu.Unlock()
			continue
		}
		t := c.Publish("devices/telemetry", 1, false, payload)
		if t.WaitTimeout(5*time.Second) && t.Error() == nil {
			h.lastPublished[id] = ts
		}
		h.mu.Unlock()
	}
}
