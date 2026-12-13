package main

import (
	"bufio"
	"context"
	"flag"
	"fmt"
	"geostream/api"
	mqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc"
	"gopkg.in/yaml.v3"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"
)

type Config struct {
	HTTP, GRPC, DB string
	Demo           int
	Interval       int
	MQTT           struct{ Broker, Topic, Client string }
	PostGIS        bool
	Precision      *int
}

func main() {
	conf := flag.String("config", "", "YAML configuration")
	file := flag.String("import", "", "import NDJSON and exit")
	demo := flag.Int("demo", -1, "number of simulated objects")
	editor := flag.String("editor", "", "optional local HTML client")
	temporary := flag.Bool("temporary", false, "use a disposable event database")
	flag.Parse()
	c := Config{HTTP: "127.0.0.1:8787", GRPC: "127.0.0.1:50051", DB: "geostream.db", Interval: 1000}
	if *conf != "" {
		f, e := os.Open(*conf)
		if e != nil {
			log.Fatal(e)
		}
		d := yaml.NewDecoder(f)
		d.KnownFields(true)
		if e = d.Decode(&c); e != nil {
			log.Fatal(e)
		}
		f.Close()
	}
	if *demo >= 0 {
		c.Demo = *demo
	}
	if c.Interval < 100 || c.Demo < 0 || c.Demo > 10000 {
		log.Fatal("interval >= 100 ms, demo 0..10000")
	}
	if *temporary {
		tmp, err := os.CreateTemp("", "geostream-*.db")
		if err != nil {
			log.Fatal(err)
		}
		c.DB = tmp.Name()
		tmp.Close()
		defer os.Remove(c.DB)
		if c.PostGIS {
			log.Fatal("temporary storage cannot mirror to PostGIS")
		}
	}
	s, e := openStore(c.DB)
	if e != nil {
		log.Fatal(e)
	}
	defer s.db.Close()
	if c.Precision != nil {
		if *c.Precision < 0 || *c.Precision > 8 {
			log.Fatal("precision must be 0..8")
		}
		k := math.Pow10(*c.Precision)
		s.processor = func(p *Point) error {
			if math.Abs(p.Lat) > 90 || math.Abs(p.Lon) > 180 {
				return fmt.Errorf("coordinates outside WGS84")
			}
			p.Lat = math.Round(p.Lat*k) / k
			p.Lon = math.Round(p.Lon*k) / k
			return nil
		}
	}
	if *file != "" {
		f, e := os.Open(*file)
		if e != nil {
			log.Fatal(e)
		}
		defer f.Close()
		scanner := bufio.NewScanner(f)
		scanner.Buffer(make([]byte, 65536), 4<<20)
		line := 0
		for scanner.Scan() {
			line++
			b, e := decode(scanner.Bytes())
			if e == nil {
				e = s.publish(b)
			}
			if e != nil {
				log.Fatalf("line %d: %v", line, e)
			}
		}
		if scanner.Err() != nil {
			log.Fatal(scanner.Err())
		}
		log.Printf("imported %d lines", line)
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	h, e := net.Listen("tcp", c.HTTP)
	if e != nil {
		log.Fatal(e)
	}
	g, e := net.Listen("tcp", c.GRPC)
	if e != nil {
		log.Fatal(e)
	}
	rpc := grpc.NewServer()
	api.RegisterStreamServer(rpc, rpcServer{s: s})
	mux := http.NewServeMux()
	mux.Handle("/", s.routes())
	if *editor != "" {
		page, err := os.ReadFile(*editor)
		if err != nil {
			log.Fatal(err)
		}
		mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Write(page)
		})
	}
	web := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 20 * time.Second}
	var wg sync.WaitGroup
	if c.MQTT.Broker != "" {
		if c.MQTT.Topic == "" || c.MQTT.Client == "" {
			log.Fatal("mqtt topic and client required")
		}
		opt := mqtt.NewClientOptions().AddBroker(c.MQTT.Broker).SetClientID(c.MQTT.Client).SetAutoReconnect(true)
		opt.SetUsername(os.Getenv("MQTT_USER")).SetPassword(os.Getenv("MQTT_PASSWORD"))
		opt.SetOnConnectHandler(func(client mqtt.Client) {
			t := client.Subscribe(c.MQTT.Topic, 1, func(_ mqtt.Client, m mqtt.Message) {
				b, e := decode(m.Payload())
				if e == nil {
					e = s.publish(b)
				}
				if e != nil {
					log.Print("MQTT: ", e)
				}
			})
			if !t.WaitTimeout(10*time.Second) || t.Error() != nil {
				log.Print("MQTT subscription failed")
				stop()
			}
		})
		client := mqtt.NewClient(opt)
		if t := client.Connect(); !t.WaitTimeout(12*time.Second) || t.Error() != nil {
			log.Fatal("MQTT connection failed")
		}
		defer client.Disconnect(500)
	}
	if c.PostGIS {
		url := os.Getenv("POSTGIS_URL")
		if url == "" {
			log.Fatal("POSTGIS_URL required")
		}
		wg.Go(func() {
			for ctx.Err() == nil {
				if err := mirror(ctx, s, url); err != nil && ctx.Err() == nil {
					log.Print("PostGIS: ", err)
				}
				select {
				case <-ctx.Done():
					return
				case <-time.After(5 * time.Second):
				}
			}
		})
	}
	if c.Demo > 0 {
		wg.Go(func() {
			ticker := time.NewTicker(time.Duration(c.Interval) * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case now := <-ticker.C:
					batch := make([]Point, c.Demo)
					for i := range batch {
						t := float64(now.UnixMilli()%3600000)/3600000*2*math.Pi*float64(20+i%15) + float64(i)
						batch[i] = Point{ID: fmt.Sprintf("demo-%03d", i), Kind: "demo", Lat: 55.03 + .013*math.Sin(t), Lon: 82.92 + .016*math.Cos(t+float64(i)*.27)}
					}
					if e := s.publish(batch); e != nil {
						log.Print(e)
						stop()
						return
					}
				}
			}
		})
	}
	log.Printf("HTTP %s | gRPC %s", h.Addr(), g.Addr())
	wg.Go(func() {
		if err := web.Serve(h); err != http.ErrServerClosed {
			log.Print(err)
			stop()
		}
	})
	wg.Go(func() {
		if err := rpc.Serve(g); err != nil {
			log.Print(err)
			stop()
		}
	})
	<-ctx.Done()
	web.Close()
	rpc.Stop()
	wg.Wait()
}

func mirror(ctx context.Context, s *Store, url string) error {
	db, e := pgx.Connect(ctx, url)
	if e != nil {
		return e
	}
	defer db.Close(context.Background())
	_, e = db.Exec(ctx, `CREATE TABLE IF NOT EXISTS geostream_events(
 seq bigint PRIMARY KEY, id text NOT NULL, kind text NOT NULL, time_ms bigint NOT NULL, geom geometry(Point,4326) NOT NULL);
 CREATE INDEX IF NOT EXISTS geostream_geom ON geostream_events USING gist(geom);`)
	if e != nil {
		return e
	}
	var seq uint64
	if e = db.QueryRow(ctx, "SELECT COALESCE(max(seq),0) FROM geostream_events").Scan(&seq); e != nil {
		return e
	}
	return s.follow(ctx, Filter{}, seq, func(p Point) error {
		_, e := db.Exec(ctx, "INSERT INTO geostream_events VALUES($1,$2,$3,$4,ST_SetSRID(ST_MakePoint($5,$6),4326)) ON CONFLICT DO NOTHING", p.Seq, p.ID, p.Kind, p.Time, p.Lon, p.Lat)
		return e
	})
}
