package main

import (
	"context"
	"geostream/api"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"net"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestStore(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.db")
	s, e := openStore(path)
	if e != nil {
		t.Fatal(e)
	}
	b := []Point{{ID: "a", Lat: 2, Time: 20}, {ID: "a", Lat: 4, Time: 10}, {ID: "b", Lat: 5}}
	if e = s.publish(b); e != nil {
		t.Fatal(e)
	}
	if s.publish([]Point{{ID: "c"}, {ID: "d", Lat: 99}}) == nil {
		t.Fatal("invalid batch")
	}
	s.db.Close()
	s, e = openStore(path)
	if e != nil {
		t.Fatal(e)
	}
	defer s.db.Close()
	f, _ := filter("", "", "-1,1,1,3")
	pts, n := s.snapshot(f)
	if n != 3 || len(pts) != 1 || pts[0].Time != 20 {
		t.Fatal(pts, n)
	}
	f, _ = filter("a", "", "")
	pts, n, e = s.history(f, 1, 3, 10)
	if e != nil || n != 3 || len(pts) != 1 || pts[0].Time != 10 {
		t.Fatal(pts, n, e)
	}
}
func TestHTTP(t *testing.T) {
	s, e := openStore(filepath.Join(t.TempDir(), "events.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.db.Close()
	m := s.routes()
	for _, tc := range []struct {
		method, path, data string
		code               int
		contains           string
	}{
		{"POST", "/v1/points", `{"id":"a","lat":1}`, 400, "missing lon"},
		{"POST", "/v1/points", `{"id":"a","lat":1,"lon":3}`, 200, `"seq":1`},
		{"GET", "/v1/points?bbox=0,0,4,4", "", 200, `"id":"a"`},
		{"GET", "/v1/points?bbox=0,0,NaN,4", "", 400, "invalid"},
		{"GET", "/v1/replay", "", 200, "event: end"},
	} {
		w := httptest.NewRecorder()
		m.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.data)))
		if w.Code != tc.code || !strings.Contains(w.Body.String(), tc.contains) {
			t.Fatal(w.Code, w.Body.String())
		}
	}
}
func TestRPC(t *testing.T) {
	s, e := openStore(filepath.Join(t.TempDir(), "events.db"))
	if e != nil {
		t.Fatal(e)
	}
	defer s.db.Close()
	l, e := net.Listen("tcp", "127.0.0.1:0")
	if e != nil {
		t.Fatal(e)
	}
	g := grpc.NewServer()
	api.RegisterStreamServer(g, rpcServer{s: s})
	go g.Serve(l)
	defer g.Stop()
	conn, e := grpc.NewClient(l.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if e != nil {
		t.Fatal(e)
	}
	defer conn.Close()
	c := api.NewStreamClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	stream, e := c.Subscribe(ctx, &api.Filter{Kind: "car"})
	if e != nil {
		t.Fatal(e)
	}
	for _, kind := range []string{"bus", "car"} {
		if _, e = c.Publish(ctx, &api.Point{Id: "x", Kind: kind}); e != nil {
			t.Fatal(e)
		}
	}
	p, e := stream.Recv()
	if e != nil || p.Seq != 2 {
		t.Fatal(p, e)
	}
}
