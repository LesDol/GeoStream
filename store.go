package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	bolt "go.etcd.io/bbolt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

type Point struct {
	ID   string  `json:"id"`
	Lat  float64 `json:"lat"`
	Lon  float64 `json:"lon"`
	Time int64   `json:"time_ms"`
	Kind string  `json:"kind"`
	Seq  uint64  `json:"seq"`
}
type Filter struct {
	ID, Kind string
	Box      []float64
}

func filter(id, kind, bbox string) (Filter, error) {
	f := Filter{ID: id, Kind: kind}
	if bbox == "" {
		return f, nil
	}
	for _, s := range strings.Split(bbox, ",") {
		x, e := strconv.ParseFloat(s, 64)
		if e != nil || math.IsNaN(x) || math.IsInf(x, 0) {
			return f, fmt.Errorf("invalid bbox")
		}
		f.Box = append(f.Box, x)
	}
	b := f.Box
	if len(b) != 4 || b[0] < -180 || b[1] < -90 || b[2] > 180 || b[3] > 90 || b[0] > b[2] || b[1] > b[3] {
		return f, fmt.Errorf("expected west,south,east,north")
	}
	return f, nil
}
func (f Filter) match(p Point) bool {
	b := f.Box
	return (f.ID == "" || p.ID == f.ID) && (f.Kind == "" || p.Kind == f.Kind) && (len(b) == 0 || p.Lon >= b[0] && p.Lat >= b[1] && p.Lon <= b[2] && p.Lat <= b[3])
}
func (p *Point) normalize() error {
	p.ID = strings.TrimSpace(p.ID)
	p.Kind = strings.ToLower(strings.TrimSpace(p.Kind))
	if p.Kind == "" {
		p.Kind = "point"
	}
	if p.Time == 0 {
		p.Time = time.Now().UnixMilli()
	}
	if p.ID == "" || len(p.ID) > 128 || len(p.Kind) > 64 || !utf8.ValidString(p.ID) || !utf8.ValidString(p.Kind) || p.Time < 0 || p.Time > 253402300799999 || math.Abs(p.Lat) > 90 || math.Abs(p.Lon) > 180 || math.IsNaN(p.Lat+p.Lon) {
		return fmt.Errorf("invalid id, kind, timestamp or WGS84 coordinates")
	}
	return nil
}

var events = []byte("events")
var latest = []byte("latest")

func key(n uint64) []byte { return binary.BigEndian.AppendUint64(nil, n) }

type Store struct {
	db        *bolt.DB
	mu        sync.RWMutex
	points    map[string]Point
	cells     map[[2]int]map[string]bool
	changed   chan struct{}
	count     uint64
	rejects   atomic.Uint64
	processor func(*Point) error
}

func cell(x, y float64) [2]int { return [2]int{int(math.Floor(x * 100)), int(math.Floor(y * 100))} }
func (s *Store) index(p Point) {
	if old, ok := s.points[p.ID]; ok {
		if old.Time > p.Time {
			return
		}
		c := cell(old.Lon, old.Lat)
		delete(s.cells[c], old.ID)
		if len(s.cells[c]) == 0 {
			delete(s.cells, c)
		}
	}
	c := cell(p.Lon, p.Lat)
	if s.cells[c] == nil {
		s.cells[c] = map[string]bool{}
	}
	s.cells[c][p.ID] = true
	s.points[p.ID] = p
}
func openStore(path string) (*Store, error) {
	db, e := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if e != nil {
		return nil, e
	}
	s := &Store{db: db, points: map[string]Point{}, cells: map[[2]int]map[string]bool{}, changed: make(chan struct{})}
	e = db.Update(func(tx *bolt.Tx) error {
		h, e := tx.CreateBucketIfNotExists(events)
		if e != nil {
			return e
		}
		s.count = h.Sequence()
		l, e := tx.CreateBucketIfNotExists(latest)
		if e != nil {
			return e
		}
		return l.ForEach(func(_, v []byte) error {
			var p Point
			if e := json.Unmarshal(v, &p); e != nil {
				return e
			}
			s.index(p)
			return nil
		})
	})
	if e != nil {
		db.Close()
		return nil, e
	}
	return s, nil
}
func (s *Store) publish(batch []Point) error {
	for i := range batch {
		p := &batch[i]
		if s.processor != nil {
			if e := s.processor(p); e != nil {
				return e
			}
		}
		if e := p.normalize(); e != nil {
			s.rejects.Add(1)
			return e
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	err := s.db.Update(func(tx *bolt.Tx) error {
		h, l := tx.Bucket(events), tx.Bucket(latest)
		for i := range batch {
			p := &batch[i]
			seq, e := h.NextSequence()
			if e != nil {
				return e
			}
			p.Seq = seq
			data, e := json.Marshal(p)
			if e != nil {
				return e
			}
			if e = h.Put(key(seq), data); e != nil {
				return e
			}
			id := []byte(p.ID)
			if prev := l.Get(id); prev != nil {
				var old Point
				if e = json.Unmarshal(prev, &old); e != nil {
					return e
				}
				if old.Time > p.Time {
					continue
				}
			}
			if e = l.Put(id, data); e != nil {
				return e
			}
		}
		return nil
	})
	if err == nil && len(batch) > 0 {
		for _, p := range batch {
			s.index(p)
		}
		s.count = batch[len(batch)-1].Seq
		close(s.changed)
		s.changed = make(chan struct{})
	}
	return err
}
func (s *Store) snapshot(f Filter) ([]Point, uint64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := []Point{}
	add := func(p Point) {
		if f.match(p) {
			out = append(out, p)
		}
	}
	if f.ID != "" {
		if p, ok := s.points[f.ID]; ok {
			add(p)
		}
	} else if b := f.Box; len(b) > 0 {
		a, z := cell(b[0], b[1]), cell(b[2], b[3])
		for c, ids := range s.cells {
			if c[0] >= a[0] && c[0] <= z[0] && c[1] >= a[1] && c[1] <= z[1] {
				for id := range ids {
					add(s.points[id])
				}
			}
		}
	} else {
		for _, p := range s.points {
			add(p)
		}
	}
	return out, s.count
}
func (s *Store) history(f Filter, after, end uint64, limit int) ([]Point, uint64, error) {
	out := []Point{}
	if after >= end {
		return out, after, nil
	}
	e := s.db.View(func(tx *bolt.Tx) error {
		c := tx.Bucket(events).Cursor()
		for k, v := c.Seek(key(after + 1)); k != nil && binary.BigEndian.Uint64(k) <= end; k, v = c.Next() {
			var p Point
			if e := json.Unmarshal(v, &p); e != nil {
				return e
			}
			after = binary.BigEndian.Uint64(k)
			if f.match(p) {
				out = append(out, p)
				if len(out) >= limit {
					break
				}
			}
		}
		return nil
	})
	return out, after, e
}
