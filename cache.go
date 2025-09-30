package cache

import (
	"context"
	"errors"
	"io"
	"log"
	"net/http"
	"sync"
	"time"
)

// Entry represents cached HTTP response
type Entry struct {
	content        []byte
	expirationTime time.Time
}

// Cache provides a thread-safe HTTP response caching mechanism
type Cache struct {
	// Mutex to protect store
	mu sync.RWMutex

	// Store to store HTTP responses
	store map[string]*Entry

	// Cache statistics
	stats struct {
		hits    int
		misses  int
		entries int
	}

	// Tracks in-flight requests to deduplicate concurrent fetches
	inFlight map[string]*sync.Cond

	// Default TTL for cache entries
	defaultTTL time.Duration

	// HTTP client for making HTTP requests
	client *http.Client
}

// NewCache creates and initializes a new Cache instance
//
// Parameters:
//
//   - defaultTTL: The default duration for which cache entries remain valid
//   - client: A configured HTTP client for making network requests
//
// Returns:
//   - *Cache: A fully initialized and ready-to-use Cache instance
//
// Usage Example:
//
//	// Create a cache with 10-minute default TTL and default HTTP client
//	cache := NewCache(10*time.Minute, nil)
//
//	// Create a cache with custom HTTP client and 1-hour TTL
//	customClient := &http.Client{
//	    Timeout: 30 * time.Second,
//	}
//	cache := NewCache(1*time.Hour, customClient)
func NewCache(defaultTTL time.Duration, client *http.Client) *Cache {
	if client == nil {
		client = http.DefaultClient
	}

	return &Cache{
		store:      make(map[string]*Entry),
		inFlight:   make(map[string]*sync.Cond),
		defaultTTL: defaultTTL,
		client:     client,
	}
}

// Fetch retrieves content for a given URL with advanced caching and deduplication strategies
//
// Parameters:
//   - ctx: Context for managing request lifecycle (cancellation, timeouts)
//   - url: Full URL to fetch content from
//   - ttlOverride: Optional duration to override default cache TTL
//
// Returns:
//   - []byte: Retrieved content from either cache or network
//   - error: Any error encountered during the fetch process
func (c *Cache) Fetch(ctx context.Context, url string, ttlOverride time.Duration) ([]byte, error) {
	// Check if request is already in flight
	if cond, exists := c.inFlight[url]; exists {
		// Wait until ongoing fetch to complete and entry will be added into store
		cond.L.Lock()
		cond.Wait()
		cond.L.Unlock()
	}

	entry, err := c.checkCache(url)
	if err == nil {
		return entry.content, nil
	}

	cond := sync.NewCond(&sync.Mutex{})
	c.inFlight[url] = cond
	// Wake up all goroutines waiting for the current fetch to complete
	defer cond.Broadcast()
	// remove url from dedup map
	defer delete(c.inFlight, url)

	content, err := c.fetchResponse(ctx, url)
	if err != nil {
		return nil, err
	}

	c.storeInCache(url, content, ttlOverride)

	return content, nil
}

// checkCache performs a thread-safe lookup of a cached entry
//
// Parameters:
//   - url: The unique key for the cache lookup (typically a full URL)
//
// Returns:
//   - *Entry: A valid, non-expired cache entry if found
//   - error: Returned if entry is not found or if entry has expired
func (c *Cache) checkCache(url string) (*Entry, error) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	entry, found := c.store[url]
	if !found {
		// Entry not found
		c.stats.misses++
		log.Println("url:", url, "cache miss")

		return nil, errors.New("cache miss")
	}

	if time.Now().After(entry.expirationTime) {
		// Entry exists but expired
		c.stats.misses++
		log.Println("url:", url, "cache expired")

		return nil, errors.New("cache expired")
	}

	// Valid entry exists
	c.stats.hits++
	log.Println("url:", url, "cache hit")

	return entry, nil
}

// fetchResponse performs an HTTP GET request with context and error handling
//
// Parameters:
//   - ctx: Context for controlling request lifecycle (cancellation, timeouts)
//   - url: Full URL to fetch content from
//
// Returns:
//   - []byte: Full response body content
//   - error: Any error encountered during the request process
func (c *Cache) fetchResponse(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, "GET", url, nil)
	if err != nil {
		log.Println("error creating request:", err)
		return nil, err
	}

	resp, err := c.client.Do(req)
	if err != nil {
		log.Println("error fetching response:", err)
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		log.Println("error fetching response, status code:", resp.StatusCode)
		return nil, errors.New("error fetching response")
	}

	defer func() {
		e := resp.Body.Close()
		if e != nil {
			log.Println("error closing response body", e)
		}
	}()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		log.Println("error reading response body", url, err)
	}

	return body, nil
}

// storeInCache adds a new entry to the cache with optional TTL override
//
// Parameters:
//   - url: The unique key for the cache entry (typically the full URL)
//   - content: The byte slice of content to be cached
//   - ttlOverride: Optional duration to override the default cache TTL
func (c *Cache) storeInCache(url string, content []byte, ttlOverride time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	now := time.Now()
	ttl := now.Add(c.defaultTTL)
	if ttlOverride > 0 {
		ttl = now.Add(ttlOverride)
	}

	c.store[url] = &Entry{content, ttl}
	c.stats.entries++
}

// Stats returns cache statistics
//
// Returns:
//   - hits: Count of successful cache lookups
//   - misses: Count of cache lookup failures
//   - entries: Total number of cached entries
func (c *Cache) Stats() (hits int, misses int, entries int) {
	return c.stats.hits, c.stats.misses, c.stats.entries
}
