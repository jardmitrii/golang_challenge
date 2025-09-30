package cache

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"testing"
	"time"
)

func TestCacheFetch(t *testing.T) {
	// TODO: simulate an HTTP server and test caching behavior
}

func TestCacheConcurrency(t *testing.T) {
	// TODO: simulate concurrent fetches for the same URL
}

func TestCacheTTL(t *testing.T) {
	counter := 0
	testServer := httptest.NewServer(http.HandlerFunc(func(res http.ResponseWriter, req *http.Request) {
		v := &counter
		*v++
		res.WriteHeader(http.StatusOK)
		res.Write([]byte("test" + strconv.Itoa(*v)))
	}))
	defer func() { testServer.Close() }()

	cache := NewCache(time.Second*5, testServer.Client())

	gotContent, err := cache.Fetch(context.Background(), testServer.URL, time.Second*2)
	if err != nil {
		t.Errorf("Fetch() error = %v", err)
		return
	}
	if string(gotContent) != "test1" {
		t.Errorf("Fetch() got= %v, want %v", gotContent, "test1")
	}

	time.Sleep(time.Second * 2)

	gotContent, err = cache.Fetch(context.Background(), testServer.URL, time.Second*2)
	if err != nil {
		t.Errorf("Fetch() error = %v", err)
		return
	}
	if string(gotContent) != "test2" {
		t.Errorf("Fetch() got= %s, want %v", gotContent, "test2")
	}
}

func TestCache_Stats(t *testing.T) {
	wantHits, wantMisses, wantEntries := 1, 3, 5
	cache := &Cache{
		stats: struct {
			hits    int
			misses  int
			entries int
		}{wantHits, wantMisses, wantEntries},
	}

	gotHits, gotMisses, gotEntries := cache.Stats()

	if gotHits != wantHits {
		t.Errorf("Stats() gotHits = %v, want %v", gotHits, wantHits)
	}
	if gotMisses != wantMisses {
		t.Errorf("Stats() gotMisses = %v, want %v", gotMisses, wantMisses)
	}
	if gotEntries != wantEntries {
		t.Errorf("Stats() gotEntries = %v, want %v", gotEntries, wantEntries)
	}
}

func TestCache_checkCache(t *testing.T) {
	ttl := time.Now().Add(time.Hour)
	content := []byte("content1")

	tests := []struct {
		name  string
		url   string
		store map[string]*Entry
		stats struct {
			hits    int
			misses  int
			entries int
		}
		want    *Entry
		wantErr bool
	}{
		{
			name: "cached",
			url:  "url1",
			store: map[string]*Entry{
				"url1": {content: content, expirationTime: ttl},
			},
			stats: struct {
				hits, misses, entries int
			}{
				hits: 1, misses: 0, entries: 0,
			},
			want: &Entry{content: content, expirationTime: ttl},
		}, {
			name:  "non-cached",
			url:   "url1",
			store: map[string]*Entry{},
			stats: struct {
				hits, misses, entries int
			}{
				hits: 0, misses: 1, entries: 0,
			},
			wantErr: true,
		}, {
			name:  "expired",
			url:   "url1",
			store: map[string]*Entry{"url1": {content: content}},
			stats: struct {
				hits, misses, entries int
			}{
				hits: 0, misses: 1, entries: 0,
			},
			wantErr: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := &Cache{store: tt.store}

			got, err := c.checkCache(tt.url)

			if (err != nil) != tt.wantErr {
				t.Errorf("checkCache() error = %v, want %v", err, tt.wantErr)
				return
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Errorf("checkCache() got = %v, want %v", got, tt.want)
			}
			if c.stats != tt.stats {
				t.Errorf("checkCache() stats = %v, want %v", c.stats, tt.stats)
			}
		})
	}
}
