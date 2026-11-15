package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"
)

type request struct {
	JSONRPC string          `json:"jsonrpc"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params"`
	ID      any             `json:"id"`
}

type settings struct {
	Enabled     bool `json:"enabled"`
	WindowSec   int  `json:"windowSec"`
	IntervalSec int  `json:"intervalSec"`
	MaxAttempts int  `json:"maxAttempts"`
}

type trackEntry struct {
	FirstSeen string `json:"firstSeen"`
	Attempts  int    `json:"attempts"`
	LastAt    string `json:"lastAt,omitempty"`
	LastError string `json:"lastError,omitempty"`
}

type hostReply struct {
	result json.RawMessage
	err    string
}

var (
	mu       sync.Mutex
	nextHost = int64(1)
	pending  = map[int64]chan hostReply{}
	outMu    sync.Mutex
)

func main() {
	go loopScan()
	in := bufio.NewScanner(os.Stdin)
	in.Buffer(make([]byte, 0, 64*1024), 8<<20)
	for in.Scan() {
		line := append([]byte(nil), in.Bytes()...)
		if len(line) == 0 {
			continue
		}
		var probe map[string]json.RawMessage
		if err := json.Unmarshal(line, &probe); err != nil {
			continue
		}
		if _, hasMethod := probe["method"]; !hasMethod {
			var resp struct {
				ID     any             `json:"id"`
				Result json.RawMessage `json:"result"`
				Error  *struct {
					Message string `json:"message"`
				} `json:"error"`
			}
			if err := json.Unmarshal(line, &resp); err != nil {
				continue
			}
			idNum, ok := asInt64(resp.ID)
			if !ok {
				continue
			}
			mu.Lock()
			ch := pending[idNum]
			delete(pending, idNum)
			mu.Unlock()
			if ch == nil {
				continue
			}
			msg := ""
			if resp.Error != nil {
				msg = resp.Error.Message
			}
			ch <- hostReply{result: resp.Result, err: msg}
			continue
		}
		var req request
		if err := json.Unmarshal(line, &req); err != nil {
			continue
		}
		go handleRequest(req)
	}
}

func handleRequest(req request) {
	switch req.Method {
	case "fleet.handshake", "fleet.ping", "ext.activate", "ext.deactivate", "ext.health", "ext.upgrade":
		reply(req.ID, map[string]any{"ok": true})
	case "fleet.shutdown":
		reply(req.ID, map[string]any{"ok": true})
		os.Exit(0)
	case "ext.postaddcheck.getSettings":
		st, err := loadSettings()
		if err != nil {
			replyErr(req.ID, err.Error())
			return
		}
		reply(req.ID, publicSettings(st))
	case "ext.postaddcheck.saveSettings":
		var p settings
		if err := json.Unmarshal(req.Params, &p); err != nil {
			replyErr(req.ID, "invalid settings")
			return
		}
		st := normalizeSettings(p)
		if err := saveSettings(&st); err != nil {
			replyErr(req.ID, err.Error())
			return
		}
		reply(req.ID, publicSettings(st))
	case "ext.postaddcheck.scan":
		res, err := scanOnce()
		if err != nil {
			replyErr(req.ID, err.Error())
			return
		}
		reply(req.ID, res)
	case "ext.postaddcheck.status":
		st, _ := loadSettings()
		tr, _ := loadTrack()
		reply(req.ID, map[string]any{
			"settings": publicSettings(st),
			"tracked":  tr,
			"count":    len(tr),
		})
	default:
		replyErr(req.ID, fmt.Sprintf("method not found: %s", req.Method))
	}
}

func publicSettings(st settings) map[string]any {
	return map[string]any{
		"enabled":     st.Enabled,
		"windowSec":   st.WindowSec,
		"intervalSec": st.IntervalSec,
		"maxAttempts": st.MaxAttempts,
	}
}

func normalizeSettings(p settings) settings {
	if p.WindowSec < 30 || p.WindowSec > 3600 {
		p.WindowSec = 180
	}
	if p.IntervalSec < 5 || p.IntervalSec > 600 {
		p.IntervalSec = 15
	}
	if p.MaxAttempts < 1 || p.MaxAttempts > 60 {
		p.MaxAttempts = 12
	}
	return p
}

func defaultSettings() settings {
	return normalizeSettings(settings{Enabled: false, WindowSec: 180, IntervalSec: 15, MaxAttempts: 12})
}

func loopScan() {
	time.Sleep(4 * time.Second)
	for {
		st, err := loadSettings()
		interval := 15
		if err == nil && st.IntervalSec > 0 {
			interval = st.IntervalSec
		}
		if err == nil && st.Enabled {
			_, _ = scanOnce()
		}
		time.Sleep(time.Duration(interval) * time.Second)
	}
}

func scanOnce() (map[string]any, error) {
	st, err := loadSettings()
	if err != nil {
		return nil, err
	}
	raw, err := hostCall("fleet.torrents.list", map[string]any{})
	if err != nil {
		return nil, err
	}
	var wrap struct {
		Torrents []struct {
			Hash string `json:"hash"`
			Name string `json:"name"`
		} `json:"torrents"`
	}
	if err := json.Unmarshal(raw, &wrap); err != nil {
		return nil, err
	}
	track, _ := loadTrack()
	if track == nil {
		track = map[string]trackEntry{}
	}
	now := time.Now().UTC()
	seen := map[string]struct{}{}
	reannounced := 0
	errors := 0
	for _, t := range wrap.Torrents {
		hash := strings.ToUpper(strings.TrimSpace(t.Hash))
		if len(hash) != 40 {
			continue
		}
		seen[hash] = struct{}{}
		ent, ok := track[hash]
		if !ok {
			ent = trackEntry{FirstSeen: now.Format(time.RFC3339)}
		}
		first, err := time.Parse(time.RFC3339, ent.FirstSeen)
		if err != nil {
			first = now
			ent.FirstSeen = now.Format(time.RFC3339)
		}
		age := now.Sub(first)
		if age > time.Duration(st.WindowSec)*time.Second {
			track[hash] = ent
			continue
		}
		if ent.Attempts >= st.MaxAttempts {
			track[hash] = ent
			continue
		}
		if err := reannounce(hash); err != nil {
			ent.LastError = err.Error()
			errors++
		} else {
			ent.Attempts++
			ent.LastAt = now.Format(time.RFC3339)
			ent.LastError = ""
			reannounced++
		}
		track[hash] = ent
	}
	// Prune hashes gone from the client and far outside the window.
	for hash, ent := range track {
		if _, ok := seen[hash]; ok {
			continue
		}
		first, err := time.Parse(time.RFC3339, ent.FirstSeen)
		if err != nil || now.Sub(first) > time.Duration(st.WindowSec)*2*time.Second {
			delete(track, hash)
		}
	}
	if err := saveTrack(track); err != nil {
		return nil, err
	}
	return map[string]any{
		"ok":          true,
		"listed":      len(wrap.Torrents),
		"tracked":     len(track),
		"reannounced": reannounced,
		"errors":      errors,
	}, nil
}

func reannounce(hash string) error {
	_, err := hostCall("fleet.torrents.action", map[string]any{
		"action": "reannounce",
		"hashes": []string{hash},
	})
	return err
}

func loadSettings() (settings, error) {
	raw, err := hostCall("fleet.storage.get", map[string]any{"key": "settings"})
	if err != nil {
		return settings{}, err
	}
	st := defaultSettings()
	if string(raw) == "null" || len(raw) == 0 {
		return st, nil
	}
	_ = json.Unmarshal(raw, &st)
	return normalizeSettings(st), nil
}

func saveSettings(st *settings) error {
	_, err := hostCall("fleet.storage.put", map[string]any{"key": "settings", "value": publicSettings(*st)})
	return err
}

func loadTrack() (map[string]trackEntry, error) {
	raw, err := hostCall("fleet.storage.get", map[string]any{"key": "track"})
	if err != nil {
		return nil, err
	}
	out := map[string]trackEntry{}
	if string(raw) == "null" || len(raw) == 0 {
		return out, nil
	}
	_ = json.Unmarshal(raw, &out)
	if out == nil {
		out = map[string]trackEntry{}
	}
	return out, nil
}

func saveTrack(m map[string]trackEntry) error {
	_, err := hostCall("fleet.storage.put", map[string]any{"key": "track", "value": m})
	return err
}

func hostCall(method string, params any) (json.RawMessage, error) {
	ch := make(chan hostReply, 1)
	mu.Lock()
	id := nextHost
	nextHost++
	pending[id] = ch
	mu.Unlock()
	b, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": method, "params": params, "id": id})
	if err != nil {
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, err
	}
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
	select {
	case reply := <-ch:
		if reply.err != "" {
			return nil, fmt.Errorf("%s", reply.err)
		}
		if len(reply.result) == 0 {
			return json.RawMessage("null"), nil
		}
		return reply.result, nil
	case <-time.After(60 * time.Second):
		mu.Lock()
		delete(pending, id)
		mu.Unlock()
		return nil, fmt.Errorf("host call timeout")
	}
}

func reply(id any, result any) {
	b, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "result": result, "id": id})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func replyErr(id any, msg string) {
	b, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"error":   map[string]any{"code": -32000, "message": msg},
		"id":      id,
	})
	outMu.Lock()
	fmt.Fprintf(os.Stdout, "%s\n", b)
	outMu.Unlock()
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}
