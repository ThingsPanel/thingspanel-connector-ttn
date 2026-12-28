package main

import (
	"bufio"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
)

var ttsID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,35}$`)

const streamLimit = 4 << 20

func Schema() map[string]any {
	return map[string]any{"type": "object", "required": []string{"source_id", "application_id", "api_key", "device_ids"}, "properties": map[string]any{
		"transport": map[string]any{"type": "string", "enum": []string{"storage", "mqtt"}, "default": "storage", "title": "Storage or live MQTT"}, "mqtt_endpoint": map[string]any{"type": "string", "title": "TLS MQTT hostname:port (e.g. eu1.cloud.thethings.network:8883)"}, "tenant_id": map[string]any{"type": "string", "title": "Tenant ID (TTN is ttn; blank for OSS)"}, "ca_pem": map[string]any{"type": "string", "title": "Optional additional MQTT trust root PEM"}, "base_url": map[string]any{"type": "string", "title": "TTS HTTPS regional API root, e.g. https://eu1.cloud.thethings.network"}, "application_id": map[string]any{"type": "string", "title": "Application ID"}, "api_key": map[string]any{"type": "string", "format": "password", "title": "Application traffic-read API key"}, "device_ids": map[string]any{"type": "string", "title": "Comma-separated registered end-device IDs (max 32)"}}}
}

type ttsConfig struct {
	base     *url.URL
	app, key string
	ids      []string
}

func config(cfg map[string]any) (ttsConfig, error) {
	var c ttsConfig
	var e error
	c.base, e = url.Parse(value(cfg, "base_url"))
	if e != nil || c.base.Scheme != "https" || c.base.Host == "" || c.base.User != nil || c.base.RawQuery != "" || c.base.Fragment != "" || strings.Trim(c.base.Path, "/") != "" {
		return c, errors.New("base_url must be HTTPS origin without credentials, path or query")
	}
	c.app = value(cfg, "application_id")
	c.key = value(cfg, "api_key")
	if !ttsID.MatchString(c.app) || c.key == "" || strings.ContainsAny(c.key, "\r\n") {
		return c, errors.New("valid application_id and api_key required")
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
		return c, errors.New("max 32 device IDs per access point")
	}
	return c, nil
}
func Discover(_ context.Context, cfg map[string]any) ([]Device, error) {
	mode := value(cfg, "transport")
	if mode != "" && mode != "storage" && mode != "mqtt" {
		return nil, errors.New("unknown transport")
	}
	if mode == "mqtt" {
		c, e := parseLiveConfig(cfg)
		if e != nil {
			return nil, e
		}
		out := make([]Device, 0, len(c.ids))
		for _, id := range c.ids {
			out = append(out, Device{ID: id, Name: id, Description: "Configured TTS MQTT device (not registry discovery)"})
		}
		return out, nil
	}
	c, e := config(cfg)
	if e != nil {
		return nil, e
	}
	out := make([]Device, 0, len(c.ids))
	for _, id := range c.ids {
		out = append(out, Device{ID: id, Name: id, Description: "Configured TTS device (not registry discovery)"})
	}
	return out, nil
}
func Collect(ctx context.Context, cfg map[string]any) (map[string]map[string]any, error) {
	if mode := value(cfg, "transport"); mode != "" && mode != "storage" {
		return nil, errors.New("storage collection only accepts storage transport")
	}
	c, e := config(cfg)
	if e != nil {
		return nil, e
	}
	return collectHTTP(ctx, c, &http.Client{Timeout: 12 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }})
}
func collectHTTP(ctx context.Context, c ttsConfig, client *http.Client) (map[string]map[string]any, error) {
	m := map[string]map[string]any{}
	for _, id := range c.ids {
		u := c.base.JoinPath("api/v3/as/applications", c.app, "devices", id, "packages/storage/uplink_message")
		q := u.Query()
		q.Set("limit", "1")
		q.Set("order", "-received_at")
		u.RawQuery = q.Encode()
		req, e := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
		if e != nil {
			return nil, errors.New("cannot construct storage request")
		}
		req.Header.Set("Authorization", "Bearer "+c.key)
		req.Header.Set("Accept", "text/event-stream")
		resp, e := client.Do(req)
		if e != nil {
			return nil, errors.New("TTS storage request failed")
		}
		if resp.StatusCode != http.StatusOK {
			resp.Body.Close()
			return nil, fmt.Errorf("TTS storage HTTP %d", resp.StatusCode)
		}
		data, e := parseStream(resp.Body, c.app, id)
		resp.Body.Close()
		if e != nil {
			return nil, e
		}
		if len(data) > 0 {
			m[id] = data
		}
	}
	return m, nil
}

type frame struct {
	Result *struct {
		IDs struct {
			Device      string `json:"device_id"`
			Application struct {
				ID string `json:"application_id"`
			} `json:"application_ids"`
			DevEUI string `json:"dev_eui"`
		} `json:"end_device_ids"`
		Received string `json:"received_at"`
		Uplink   *struct {
			FCnt    *uint32        `json:"f_cnt"`
			FPort   *uint32        `json:"f_port"`
			Payload string         `json:"frm_payload"`
			Decoded map[string]any `json:"decoded_payload"`
			RX      []struct {
				RSSI *float64 `json:"rssi"`
				SNR  *float64 `json:"snr"`
			} `json:"rx_metadata"`
		} `json:"uplink_message"`
	} `json:"result"`
	Error json.RawMessage `json:"error"`
}

func parseStream(r io.Reader, app, id string) (map[string]any, error) {
	raw, e := io.ReadAll(io.LimitReader(r, streamLimit+1))
	if e != nil || len(raw) > streamLimit {
		return nil, errors.New("storage response incomplete or too large")
	}
	s := bufio.NewScanner(strings.NewReader(string(raw)))
	s.Buffer(make([]byte, 4096), streamLimit)
	var latest time.Time
	var out map[string]any
	for s.Scan() {
		line := strings.TrimSpace(s.Text())
		if line == "" {
			continue
		}
		d := json.NewDecoder(strings.NewReader(line))
		d.UseNumber()
		var f frame
		if e = d.Decode(&f); e != nil || f.Result == nil || len(f.Error) > 0 {
			return nil, errors.New("invalid TTS stream entry")
		}
		var extra any
		if d.Decode(&extra) != io.EOF {
			return nil, errors.New("trailing data in TTS stream")
		}
		x := f.Result
		if x.IDs.Device != id || (x.IDs.Application.ID != "" && x.IDs.Application.ID != app) || x.Uplink == nil {
			return nil, errors.New("unexpected TTS device/application/message")
		}
		ts, e := time.Parse(time.RFC3339Nano, x.Received)
		if e != nil || ts.IsZero() {
			return nil, errors.New("invalid reception timestamp")
		}
		if !latest.IsZero() && !ts.After(latest) {
			continue
		}
		v := x.Uplink
		data := map[string]any{"source_received_at": ts.UTC().Format(time.RFC3339Nano)}
		if x.IDs.DevEUI != "" {
			data["dev_eui"] = x.IDs.DevEUI
		}
		if v.FCnt != nil {
			data["frame_counter"] = *v.FCnt
		}
		if v.FPort != nil {
			data["f_port"] = *v.FPort
		}
		if v.Payload != "" {
			if _, e := base64.StdEncoding.DecodeString(v.Payload); e != nil {
				return nil, errors.New("invalid frm_payload")
			}
			data["frm_payload_base64"] = v.Payload
		}
		for _, rx := range v.RX {
			if rx.RSSI != nil {
				cur, ok := data["max_rssi_dbm"].(float64)
				if !ok || *rx.RSSI > cur {
					data["max_rssi_dbm"] = *rx.RSSI
				}
			}
			if rx.SNR != nil {
				cur, ok := data["max_snr_db"].(float64)
				if !ok || *rx.SNR > cur {
					data["max_snr_db"] = *rx.SNR
				}
			}
		}
		for k, v := range v.Decoded {
			if safeKey(k) {
				switch v.(type) {
				case string, bool, json.Number:
					data["decoded_"+k] = v
				}
			}
		}
		out = data
		latest = ts
	}
	if e = s.Err(); e != nil {
		return nil, errors.New("invalid TTS NDJSON stream")
	}
	return out, nil
}

var keyRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,47}$`)

func safeKey(s string) bool { return keyRE.MatchString(s) }
