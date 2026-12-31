package main

import (
	"context"
	"fmt"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	mqtt "github.com/eclipse/paho.mqtt.golang"
	sdk "github.com/thingspanel/device-connector-sdk-go"
)

func decodeHomie(typ, raw string) (any, bool) {
	if raw == "" || len(raw) > 256 {
		return nil, false
	}
	switch typ {
	case "integer":
		x, e := strconv.ParseInt(raw, 10, 53)
		return float64(x), e == nil
	case "float":
		x, e := strconv.ParseFloat(raw, 64)
		return x, e == nil && !math.IsNaN(x) && !math.IsInf(x, 0)
	case "boolean":
		return raw == "true", raw == "true" || raw == "false"
	case "string", "enum", "color":
		return raw, true
	}
	return nil, false
}

// Properties are not assumed to have a physical measurement timestamp.
// A retained bootstrap snapshot is admitted once per distinct value;
// non-retained incoming events carry their receipt age. Reconnect clears
// lifecycle/schema state but never writes identical retained snapshots again.
type homieValue struct {
	raw      string
	at       time.Time
	seq      uint64
	retained bool
}
type homieEvent struct {
	key     string
	value   homieValue
	decoded any
}
type homieSession struct {
	events         []homieEvent
	overflow       bool
	revision       uint64
	mu             sync.Mutex
	version, state string
	types          map[string]string
	values         map[string]homieValue
	serial         uint64
	active         bool
}

func newHomieSession() *homieSession {
	return &homieSession{types: map[string]string{}, values: map[string]homieValue{}, active: true}
}
func (s *homieSession) apply(base string, f frame, now time.Time) {
	if len(f.payload) > 1024 || len(f.topic) > 512 || !strings.HasPrefix(f.topic, base+"/") {
		return
	}
	parts := strings.Split(strings.TrimPrefix(f.topic, base+"/"), "/")
	raw := string(f.payload)
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active {
		return
	}
	if len(parts) == 1 {
		switch parts[0] {
		case "$homie":
			if s.version != "" && s.version != raw {
				s.types = map[string]string{}
				s.values = map[string]homieValue{}
				s.events = nil
				s.revision++
			}
			if s.version != raw {
				s.revision++
			}
			s.version = raw
		case "$state":
			// A lifecycle transition away from ready invalidates pending prior readings.
			if s.state == "ready" && raw != "ready" {
				s.values = map[string]homieValue{}
				s.events = nil
				s.revision++
			}
			if s.state != raw {
				s.revision++
			}
			s.state = raw
		}
		return
	}
	if len(parts) < 2 || !segment.MatchString(parts[0]) || !segment.MatchString(parts[1]) {
		return
	}
	key := parts[0] + "/" + parts[1]
	if len(key) > 40 {
		return
	}
	if len(parts) == 3 && parts[2] == "$datatype" {
		old, exists := s.types[key]
		if raw == "" {
			delete(s.types, key)
			delete(s.values, key)
			s.events = nil
			s.revision++
			return
		}
		if !exists && len(s.types) >= 128 {
			return
		}
		if exists && old != raw {
			delete(s.values, key)
			s.events = nil
			s.revision++
		}
		s.types[key] = raw
		return
	}
	if len(parts) != 2 {
		return
	}
	if raw == "" {
		delete(s.values, key)
		s.events = nil
		s.revision++
		return
	}
	if _, exists := s.values[key]; !exists && len(s.values) >= 128 {
		return
	}
	s.serial++
	v := homieValue{raw: raw, at: now, seq: s.serial, retained: f.retained}
	s.values[key] = v
	if !f.retained && s.version == "4.0.0" && s.state == "ready" {
		if decoded, ok := decodeHomie(s.types[key], raw); ok {
			if len(s.events) >= 256 {
				s.overflow = true
				s.events = nil
				return
			}
			if !s.overflow {
				s.events = append(s.events, homieEvent{key: fieldName(key), value: v, decoded: decoded})
			}
		}
	}
}
func (s *homieSession) isReady(revision uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.revision == revision && s.active && !s.overflow && s.version == "4.0.0" && s.state == "ready"
}
func (s *homieSession) disconnect() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active = false
	s.values = map[string]homieValue{}
	s.events = nil
	s.revision++
}

type homieSnapshot struct {
	revision uint64
	events   []homieEvent
	overflow bool
	ready    bool
	fields   map[string]homieValue
	decoded  map[string]any
}

func (s *homieSession) snapshot() homieSnapshot {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := homieSnapshot{fields: map[string]homieValue{}, decoded: map[string]any{}}
	out.overflow = s.overflow
	out.revision = s.revision
	if !s.active || s.version != "4.0.0" || s.state != "ready" || s.overflow {
		return out
	}
	out.ready = true
	out.events = append([]homieEvent(nil), s.events...)
	s.events = nil
	for key, val := range s.values {
		if v, ok := decodeHomie(s.types[key], val.raw); ok {
			field := fieldName(key)
			out.decoded[field] = v
			out.fields[field] = val
		}
	}
	return out
}

type seenHomie struct {
	raw     string
	seq     uint64
	session *homieSession
}
type homieWorker struct {
	gen    uint64
	cfg    map[string]any
	token  string
	cancel context.CancelFunc
}

func connectHomie(cfg map[string]any, id string, s *homieSession) (mqtt.Client, error) {
	prefix, e := validScope(cfg)
	if e != nil {
		return nil, e
	}
	uri := os.Getenv("MQTT_SOURCE_BROKER")
	u, e := url.Parse(uri)
	if e != nil || u.Host == "" || (u.Scheme != "tcp" && u.Scheme != "ssl") || u.User != nil || u.Path != "" || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("invalid source broker")
	}
	base := prefix + "/" + value(cfg, "remote_id")
	opts := mqtt.NewClientOptions().AddBroker(uri).SetClientID(fmt.Sprintf("tp-homie-%s-%d", deviceNumber(id), time.Now().UnixNano())).SetUsername(value(cfg, "mqtt_username")).SetPassword(value(cfg, "mqtt_password")).SetConnectTimeout(3 * time.Second).SetAutoReconnect(false).SetCleanSession(true)
	c := mqtt.NewClient(opts)
	if t := c.Connect(); !t.WaitTimeout(4*time.Second) || t.Error() != nil {
		c.Disconnect(0)
		return nil, fmt.Errorf("source connection failed")
	}
	cb := func(_ mqtt.Client, m mqtt.Message) {
		s.apply(base, frame{m.Topic(), m.Payload(), m.Retained()}, time.Now())
	}
	if t := c.Subscribe(base+"/#", 1, cb); !t.WaitTimeout(3*time.Second) || t.Error() != nil {
		c.Disconnect(0)
		return nil, fmt.Errorf("source subscription failed")
	}
	return c, nil
}

// Dedicated subscription per binding prevents reuse of credentials or cached
// snapshots across tenant/access contexts even when their strings match.
func (h *handler) runHomie(ctx context.Context, id string, w homieWorker) {
	known := map[string]seenHomie{}
	status := ""
	sendStatus := func(next string) {
		if status != next && h.sendState(id, w.token, w.cfg, next, w.gen) {
			status = next
		}
	}
	for ctx.Err() == nil {
		s := newHomieSession()
		c, e := connectHomie(w.cfg, id, s)
		if e == nil {
			tick := time.NewTicker(time.Second)
		loop:
			for {
				select {
				case <-ctx.Done():
					break loop
				case <-tick.C:
				}
				if !c.IsConnected() {
					break
				}
				snapshot := s.snapshot()
				if snapshot.overflow {
					break loop
				}
				if !snapshot.ready || len(snapshot.fields) == 0 {
					sendStatus("0")
					continue
				}
				for _, ev := range snapshot.events {
					// Re-check state before publication after inspecting the queue.
					if !s.isReady(snapshot.revision) || ctx.Err() != nil {
						break
					}
					if h.sendFresh(id, w.token, w.cfg, map[string]any{ev.key: ev.decoded}, w.gen, ev.value.at) {
						known[ev.key] = seenHomie{raw: marshal(ev.decoded), seq: ev.value.seq, session: s}
						status = "1"
					}
				}
				if !s.isReady(snapshot.revision) {
					sendStatus("0")
					continue
				}
				for k, f := range snapshot.fields {
					prev, exists := known[k]
					if exists && ((prev.session == s && prev.seq >= f.seq) || (f.retained && prev.raw == marshal(snapshot.decoded[k]))) {
						continue
					}
					if !s.isReady(snapshot.revision) || ctx.Err() != nil {
						break
					}
					if h.sendFresh(id, w.token, w.cfg, map[string]any{k: snapshot.decoded[k]}, w.gen, f.at) {
						known[k] = seenHomie{raw: marshal(snapshot.decoded[k]), seq: f.seq, session: s}
						status = "1"
					}
				}
				if s.isReady(snapshot.revision) {
					accepted := false
					for k, v := range snapshot.decoded {
						if prev, ok := known[k]; ok && prev.raw == marshal(v) {
							accepted = true
							break
						}
					}
					if accepted {
						sendStatus("1")
					}
				}

			}
			tick.Stop()
			s.disconnect()
			c.Disconnect(0)
		}
		if ctx.Err() != nil {
			return
		}
		sendStatus("0")
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}
func (h *handler) runStreams(ctx context.Context) {
	workers := map[string]homieWorker{}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	defer func() {
		for _, w := range workers {
			w.cancel()
		}
		for id := range h.boundIDs() {
			_ = h.OnDeviceDelete(context.Background(), sdk.DeviceDeleteRequest{DeviceID: id})
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		case <-h.streamWake:
		}
		cfg, tok, gen := h.streamSnapshot()
		for id, w := range workers {
			x, ok := cfg[id]
			if !ok || !authorizedIdentity(x) || w.gen != gen[id] {
				w.cancel()
				delete(workers, id)
			}
		}
		for id, x := range cfg {
			if !authorizedIdentity(x) || tok[id] == "" || len(workers) >= 64 {
				continue
			}
			if _, ok := workers[id]; ok {
				continue
			}
			child, cancel := context.WithCancel(ctx)
			w := homieWorker{gen: gen[id], cfg: x, token: tok[id], cancel: cancel}
			workers[id] = w
			go h.runHomie(child, id, w)
		}
	}
}
