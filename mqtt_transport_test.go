package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"
)

func readPacket(r *bufio.Reader) (byte, []byte, error) {
	head, e := r.ReadByte()
	if e != nil {
		return 0, nil, e
	}
	n, mult := 0, 1
	for i := 0; i < 4; i++ {
		b, e := r.ReadByte()
		if e != nil {
			return 0, nil, e
		}
		n += int(b&127) * mult
		if b&128 == 0 {
			p := make([]byte, n)
			_, e = io.ReadFull(r, p)
			return head, p, e
		}
		mult *= 128
	}
	return 0, nil, errors.New("bad MQTT length")
}
func writePacket(w io.Writer, head byte, p []byte) error {
	n := len(p)
	raw := []byte{head}
	for {
		b := byte(n % 128)
		n /= 128
		if n > 0 {
			b |= 128
		}
		raw = append(raw, b)
		if n == 0 {
			break
		}
	}
	raw = append(raw, p...)
	_, e := w.Write(raw)
	return e
}
func mqttString(s string) []byte {
	b := make([]byte, 2+len(s))
	binary.BigEndian.PutUint16(b[:2], uint16(len(s)))
	copy(b[2:], s)
	return b
}
func mqttFixture(t *testing.T, opts *mqtt.ClientOptions, topic, payload string, grant byte, run func(context.Context, *mqtt.ClientOptions, func(string, map[string]any)) error) {
	t.Helper()
	httpFixture := httptest.NewTLSServer(http.NotFoundHandler())
	cert := httpFixture.TLS.Certificates[0]
	ca := x509.NewCertPool()
	ca.AddCert(httpFixture.Certificate())
	httpFixture.Close()
	cfg := &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}
	l, e := tls.Listen("tcp", "127.0.0.1:0", cfg)
	if e != nil {
		t.Fatal(e)
	}
	defer l.Close()
	opts.Servers = []*url.URL{{Scheme: "ssl", Host: l.Addr().String()}}
	opts.TLSConfig = &tls.Config{RootCAs: ca, ServerName: "example.com", MinVersion: tls.VersionTLS12}
	// httptest certificate has example.com DNS subject.
	broker := make(chan error, 1)
	go func() {
		c, e := l.Accept()
		if e != nil {
			broker <- e
			return
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(15 * time.Second))
		r := bufio.NewReader(c)
		head, _, e := readPacket(r)
		if e != nil || head != 0x10 {
			broker <- fmt.Errorf("missing MQTT CONNECT: %v", e)
			return
		}
		if e = writePacket(c, 0x20, []byte{0, 0}); e != nil {
			broker <- e
			return
		}
		head, p, e := readPacket(r)
		if e != nil || head != 0x82 || len(p) < 5 {
			broker <- fmt.Errorf("missing MQTT SUBSCRIBE %v", e)
			return
		}
		n := int(binary.BigEndian.Uint16(p[2:4]))
		if n+5 != len(p) || string(p[4:4+n]) != topic {
			broker <- errors.New("unexpected topic subscription")
			return
		}
		if e = writePacket(c, 0x90, []byte{p[0], p[1], grant}); e != nil {
			broker <- e
			return
		}
		if grant == 0x80 {
			broker <- nil
			_, _, _ = readPacket(r)
			return
		}
		if e = writePacket(c, 0x30, append(mqttString(topic), []byte(payload)...)); e != nil {
			broker <- e
			return
		}
		broker <- nil
		_, _, _ = readPacket(r)
	}()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	seen := make(chan map[string]any, 1)
	finished := make(chan error, 1)
	go func() {
		finished <- run(ctx, opts, func(_ string, d map[string]any) {
			select {
			case seen <- d:
			default:
			}
		})
	}()
	select {
	case e := <-broker:
		if e != nil {
			t.Fatal(e)
		}
	case <-ctx.Done():
		t.Fatal("broker did not observe connection")
	}
	if grant == 0x80 {
		select {
		case err := <-finished:
			if err == nil {
				t.Fatal("denied subscription returned success")
			}
		case <-ctx.Done():
			t.Fatal("denied subscription did not fail promptly")
		}
		select {
		case <-seen:
			t.Fatal("denied subscription emitted telemetry")
		default:
		}
		return
	}
	select {
	case d := <-seen:
		if len(d) == 0 {
			t.Fatal("empty telemetry")
		}
	case <-ctx.Done():
		t.Fatal("callback did not receive MQTT telemetry")
	}
	cancel()
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("stream did not stop")
	}
}
func TestTLSMQTTSubscribeAndPublish(t *testing.T) {
	c, e := parseLiveConfig(map[string]any{"mqtt_endpoint": "example.test:8883", "application_id": "app-a", "tenant_id": "ttn", "api_key": "synthetic", "device_ids": "meter-a"})
	if e != nil {
		t.Fatal(e)
	}
	o, e := liveOptions(c)
	if e != nil {
		t.Fatal(e)
	}
	var old map[string]json.RawMessage
	_ = json.Unmarshal([]byte(sampleTTN), &old)
	mqttFixture(t, o, c.topic("meter-a"), string(old["result"]), 0, func(ctx context.Context, o *mqtt.ClientOptions, emit func(string, map[string]any)) error {
		return streamMQTT(ctx, c, o, emit)
	})
}

func TestDeniedMQTTSubscription(t *testing.T) {
	c, e := parseLiveConfig(map[string]any{"mqtt_endpoint": "example.test:8883", "application_id": "app-a", "tenant_id": "ttn", "api_key": "synthetic", "device_ids": "meter-a"})
	if e != nil {
		t.Fatal(e)
	}
	o, e := liveOptions(c)
	if e != nil {
		t.Fatal(e)
	}
	mqttFixture(t, o, c.topic("meter-a"), "", 0x80, func(ctx context.Context, o *mqtt.ClientOptions, emit func(string, map[string]any)) error {
		return streamMQTT(ctx, c, o, emit)
	})
}
