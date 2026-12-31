package main

import (
	"context"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	broker "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"
	sdk "github.com/thingspanel/device-connector-sdk-go"
	"net"
	"testing"
	"time"
)

func TestHomieLifecycle(t *testing.T) {
	s := newHomieSession()
	base := "homie/device"
	now := time.Now()
	apply := func(topic, raw string, retain bool) {
		s.apply(base, frame{base + "/" + topic, []byte(raw), retain}, now)
	}
	apply("$homie", "4.0.0", true)
	apply("room/temp/$datatype", "float", true)
	apply("room/temp", "0", true)
	if s.snapshot().ready {
		t.Fatal("init considered ready")
	}
	apply("$state", "ready", true)
	a := s.snapshot()
	if !a.ready || a.decoded[fieldName("room/temp")] != float64(0) || !a.fields[fieldName("room/temp")].retained {
		t.Fatal(a)
	}
	apply("room/temp", "1", false)
	apply("room/temp", "2", false)
	a = s.snapshot()
	if len(a.events) != 2 || a.events[0].decoded != float64(1) || a.events[1].decoded != float64(2) {
		t.Fatal("burst lost", a)
	}
	apply("room/temp", "3", false)
	apply("$state", "lost", false)
	a = s.snapshot()
	if a.ready || len(a.events) != 0 {
		t.Fatal("lost state exposed stale event")
	}
	apply("$state", "ready", false)
	a = s.snapshot()
	if len(a.fields) != 0 {
		t.Fatal("old state replay")
	}
	apply("room/temp", "4", false)
	apply("room/temp/$datatype", "", true)
	a = s.snapshot()
	if len(a.fields) != 0 || len(a.events) != 0 {
		t.Fatal("deleted property replay")
	}
	s.apply(base, frame{"foreign/device/room/temp", []byte("90"), false}, now)
	if len(s.snapshot().fields) != 0 {
		t.Fatal("foreign topic")
	}
}
func TestHomieContinuousMQTT(t *testing.T) {
	listener, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	addr := listener.Addr().String()
	listener.Close()
	b := broker.New(nil)
	if e = b.AddHook(new(auth.AllowHook), nil); e != nil {
		t.Fatal(e)
	}
	if e = b.AddListener(listeners.NewTCP(listeners.Config{ID: "homie", Address: addr})); e != nil {
		t.Fatal(e)
	}
	if e = b.Serve(); e != nil {
		t.Fatal(e)
	}
	defer b.Close()
	uri := "tcp://" + addr
	t.Setenv("MQTT_SOURCE_BROKER", uri)
	t.Setenv("MQTT_SOURCE_ALLOWED_PREFIXES", "homie")
	p := mqtt.NewClient(mqtt.NewClientOptions().AddBroker(uri).SetClientID("fixture-homie"))
	if tok := p.Connect(); !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("connect")
	}
	defer p.Disconnect(0)
	type event struct{ topic, payload string }
	got := make(chan event, 100)
	if tok := p.SubscribeMultiple(map[string]byte{"devices/telemetry": 1, "devices/status/homie-id": 1}, func(_ mqtt.Client, m mqtt.Message) { got <- event{m.Topic(), string(m.Payload())} }); !tok.WaitTimeout(time.Second) || tok.Error() != nil {
		t.Fatal("subscribe")
	}
	pub := func(topic, body string, retain bool) {
		if tok := p.Publish(topic, 1, retain, body); !tok.WaitTimeout(time.Second) || tok.Error() != nil {
			t.Fatal("publish")
		}
	}
	pub("homie/device/$homie", "4.0.0", true)
	pub("homie/device/room/temp/$datatype", "float", true)
	pub("homie/device/room/temp", "0", true)
	pub("homie/device/$state", "ready", true)
	h := newHandler(sdk.ConnectorInfo{MQTTBroker: uri})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := map[string]any{"topic_prefix": "homie", "remote_id": "device", "device_number": deviceNumber("homie/device")}
	if e = h.OnDeviceAdd(ctx, sdk.DeviceAddRequest{DeviceID: "homie-id", DeviceConfig: cfg, AccessToken: "synthetic"}); e != nil {
		t.Fatal(e)
	}
	go h.runTelemetry(ctx)
	read := func(expected float64) {
		timeout := time.After(6 * time.Second)
		for {
			select {
			case ev := <-got:
				if ev.topic != "devices/telemetry" {
					continue
				}
				x := jsonMap([]byte(ev.payload))
				if x[fieldName("room/temp")] != expected || x["observed_at"] == nil {
					t.Fatal(x)
				}
				return
			case <-timeout:
				t.Fatal("missing sample")
			}
		}
	}
	waitState := func(v string) {
		timeout := time.After(5 * time.Second)
		for {
			select {
			case ev := <-got:
				if ev.topic == "devices/status/homie-id" && ev.payload == v {
					return
				}
				if ev.topic == "devices/telemetry" {
					t.Fatal("unexpected sample", ev)
				}
			case <-timeout:
				t.Fatal("missing state", v)
			}
		}
	}
	quiet := func(d time.Duration) {
		deadline := time.After(d)
		for {
			select {
			case ev := <-got:
				if ev.topic == "devices/telemetry" {
					t.Fatal("duplicate or unauthorized sample", ev)
				}
			case <-deadline:
				return
			}
		}
	}
	read(0)
	waitState("1")
	quiet(4 * time.Second)
	pub("homie/other/room/temp", "99", false)
	quiet(2 * time.Second)
	pub("homie/device/room/temp", "1", false)
	pub("homie/device/room/temp", "2", false)
	read(1)
	read(2)
	quiet(2 * time.Second)
	pub("homie/device/$state", "lost", true)
	waitState("0")
	quiet(time.Second)
	pub("homie/device/$state", "ready", true)
	quiet(2 * time.Second)
	pub("homie/device/room/temp", "3", false)
	read(3)
	waitState("1")
	if e = h.OnDeviceDelete(ctx, sdk.DeviceDeleteRequest{DeviceID: "homie-id"}); e != nil {
		t.Fatal(e)
	}
	pub("homie/device/room/temp", "4", false)
	quiet(3 * time.Second)
}
