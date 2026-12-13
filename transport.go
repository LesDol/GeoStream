package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"geostream/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"io"
	"net/http"
	"strconv"
	"time"
)

func decode(data []byte) ([]Point, error) {
	data = bytes.TrimSpace(data)
	if len(data) == 0 {
		return nil, fmt.Errorf("empty payload")
	}
	if data[0] != '[' {
		data = append(append([]byte{'['}, data...), ']')
	}
	var items []map[string]json.RawMessage
	if e := json.Unmarshal(data, &items); e != nil {
		return nil, e
	}
	if len(items) == 0 || len(items) > 10000 {
		return nil, fmt.Errorf("expected 1..10000 points")
	}
	out := make([]Point, len(items))
	for i, m := range items {
		for _, k := range []string{"lat", "lon"} {
			if m[k] == nil || string(m[k]) == "null" {
				return nil, fmt.Errorf("missing %s", k)
			}
		}
		b, _ := json.Marshal(m)
		if e := json.Unmarshal(b, &out[i]); e != nil {
			return nil, e
		}
	}
	return out, nil
}
func (s *Store) cursor() (uint64, <-chan struct{}) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.count, s.changed
}
func (s *Store) follow(ctx context.Context, f Filter, after uint64, send func(Point) error) error {
	for {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		end, ch := s.cursor()
		if after >= end {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ch:
				continue
			}
		}
		batch, next, e := s.history(f, after, end, 256)
		if e != nil {
			return e
		}
		for _, p := range batch {
			if e = send(p); e != nil {
				return e
			}
		}
		after = next
	}
}
func respond(w http.ResponseWriter, data any) {
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(data)
}
func (s *Store) routes() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		n, _ := s.cursor()
		respond(w, map[string]any{"status": "ok", "seq": n})
	})
	m.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		s.mu.RLock()
		n, total := len(s.points), s.count
		s.mu.RUnlock()
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		fmt.Fprintf(w, "geostream_events_total %d\ngeostream_objects %d\ngeostream_validation_errors_total %d\n", total, n, s.rejects.Load())
	})
	m.HandleFunc("POST /v1/points", func(w http.ResponseWriter, r *http.Request) {
		data, e := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<20))
		if e != nil {
			http.Error(w, "payload too large", 413)
			return
		}
		batch, e := decode(data)
		if e == nil {
			e = s.publish(batch)
		}
		if e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		respond(w, batch)
	})
	m.HandleFunc("GET /v1/{action}", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		f, e := filter(q.Get("id"), q.Get("kind"), q.Get("bbox"))
		if e != nil {
			http.Error(w, e.Error(), 400)
			return
		}
		end, _ := s.cursor()
		raw := q.Get("after")
		if r.Header.Get("Last-Event-ID") != "" {
			raw = r.Header.Get("Last-Event-ID")
		}
		var after uint64
		if raw != "" {
			after, e = strconv.ParseUint(raw, 10, 64)
			if e != nil || after > end {
				http.Error(w, "invalid cursor", 400)
				return
			}
		}
		switch r.PathValue("action") {
		case "points":
			points, seq := s.snapshot(f)
			respond(w, map[string]any{"points": points, "seq": seq})
		case "history":
			limit := 500
			if q.Has("limit") {
				limit, e = strconv.Atoi(q.Get("limit"))
				if e != nil || limit < 1 || limit > 10000 {
					http.Error(w, "invalid limit", 400)
					return
				}
			}
			batch, next, e := s.history(f, after, end, limit)
			if e != nil {
				http.Error(w, e.Error(), 500)
				return
			}
			respond(w, map[string]any{"points": batch, "next": next, "more": next < end})
		case "stream", "replay":
			live := r.PathValue("action") == "stream"
			if live && raw == "" {
				after = end
			}
			speed := 1.0
			if q.Has("speed") {
				speed, e = strconv.ParseFloat(q.Get("speed"), 64)
				if e != nil || !(speed >= 0.1 && speed <= 1000) {
					http.Error(w, "invalid speed", 400)
					return
				}
			}
			w.Header().Set("Content-Type", "text/event-stream")
			w.Header().Set("Cache-Control", "no-cache")
			rc := http.NewResponseController(w)
			fmt.Fprint(w, ": connected\n\n")
			rc.Flush()
			var prev int64
			send := func(p Point) error {
				if !live && prev > 0 && p.Time > prev {
					ms := float64(p.Time-prev) / speed
					for ms > 0 {
						step := min(ms, 60000)
						select {
						case <-r.Context().Done():
							return r.Context().Err()
						case <-time.After(time.Duration(step * 1e6)):
						}
						ms -= step
					}
				}
				prev = p.Time
				data, _ := json.Marshal(p)
				rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
				_, err := fmt.Fprintf(w, "id: %d\ndata: %s\n\n", p.Seq, data)
				if err == nil {
					err = rc.Flush()
				}
				rc.SetWriteDeadline(time.Time{})
				return err
			}
			if live {
				s.follow(r.Context(), f, after, send)
				return
			}
			for after < end {
				batch, next, e := s.history(f, after, end, 256)
				if e != nil {
					return
				}
				for _, p := range batch {
					if send(p) != nil {
						return
					}
				}
				after = next
			}
			fmt.Fprint(w, "event: end\ndata: {}\n\n")
		default:
			http.NotFound(w, r)
		}
	})
	return m
}

type rpcServer struct {
	api.UnimplementedStreamServer
	s *Store
}

func protoPoint(p Point) *api.Point {
	return &api.Point{Id: p.ID, Lat: p.Lat, Lon: p.Lon, Kind: p.Kind, TimeMs: p.Time, Seq: p.Seq}
}
func (r rpcServer) Publish(ctx context.Context, p *api.Point) (*api.Point, error) {
	b := []Point{{ID: p.Id, Lat: p.Lat, Lon: p.Lon, Kind: p.Kind, Time: p.TimeMs}}
	if e := r.s.publish(b); e != nil {
		return nil, status.Error(codes.InvalidArgument, e.Error())
	}
	return protoPoint(b[0]), nil
}
func (r rpcServer) Subscribe(q *api.Filter, stream grpc.ServerStreamingServer[api.Point]) error {
	f, e := filter(q.Id, q.Kind, q.Bbox)
	if e != nil {
		return status.Error(codes.InvalidArgument, e.Error())
	}
	return r.s.follow(stream.Context(), f, q.After, func(p Point) error { return stream.Send(protoPoint(p)) })
}
