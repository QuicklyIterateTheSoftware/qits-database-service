// Package owners knows which application owns each database: the app whose
// `resources:` line in qits-deployments provisioned it. It reads the map from
// qits-deployments, keeps it in memory and reads it again every few minutes.
// A database it does not know, or any database while the map was never read,
// is owned by "-".
package owners

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
)

// Unknown is the application of a database no app claims.
const Unknown = "-"

// Path is qits-deployments' read API of the database claims (operationId
// listDatabaseClaims), below its origin.
const Path = "/deployments/api/claims/databases"

// Source reads the database-to-application map.
type Source interface {
	Owners(ctx context.Context) (map[string]string, error)
}

// Claims is the read API's answer. Only the fields this service reads are
// declared.
type Claims struct {
	Claims []Claim `json:"claims"`
}

// Claim is one database a `resources:` line provisioned.
type Claim struct {
	Database        string `json:"database"`
	ApplicationName string `json:"applicationName"`
}

// HTTPSource reads the map from qits-deployments.
type HTTPSource struct {
	// BaseURL is qits-deployments' origin.
	BaseURL string
	// Client sends the request with the service's bearer (httpx.NewClient).
	Client *http.Client
}

// Owners reads the map: GET <origin>/deployments/api/claims/databases.
func (s *HTTPSource) Owners(ctx context.Context) (map[string]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(s.BaseURL, "/")+Path, nil)
	if err != nil {
		return nil, fmt.Errorf("owners: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	client := s.Client
	if client == nil {
		client = http.DefaultClient
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("owners: %w", err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		snippet, _ := io.ReadAll(io.LimitReader(res.Body, 256))
		return nil, fmt.Errorf("owners: qits-deployments answered %d: %s", res.StatusCode, strings.TrimSpace(string(snippet)))
	}
	var claims Claims
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&claims); err != nil {
		return nil, fmt.Errorf("owners: the answer is not a list of claims: %w", err)
	}
	out := make(map[string]string, len(claims.Claims))
	for _, c := range claims.Claims {
		if c.Database != "" && c.ApplicationName != "" {
			out[c.Database] = c.ApplicationName
		}
	}
	return out, nil
}

// Cache holds the last map it read.
type Cache struct {
	src Source
	log *slog.Logger

	mu        sync.RWMutex
	owners    map[string]string
	readAt    time.Time
	available bool
}

// NewCache builds a cache over src. A nil src means no qits-deployments is
// known: every database is owned by Unknown.
func NewCache(src Source, log *slog.Logger) *Cache {
	if log == nil {
		log = slog.Default()
	}
	return &Cache{src: src, log: log}
}

// Application is the owner of database, Unknown when the map does not name it.
func (c *Cache) Application(database string) string {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if app, ok := c.owners[database]; ok {
		return app
	}
	return Unknown
}

// Available tells whether the last read succeeded.
func (c *Cache) Available() bool {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.available
}

// Refresh reads the map once. On a failure it keeps the map it had, so a
// short qits-deployments outage does not drop every label to Unknown.
func (c *Cache) Refresh(ctx context.Context) error {
	if c.src == nil {
		return nil
	}
	m, err := c.src.Owners(ctx)
	c.mu.Lock()
	defer c.mu.Unlock()
	if err != nil {
		if c.available {
			c.log.Warn("cannot read the database owners from qits-deployments; keeping the last map", "error", err)
		}
		c.available = false
		return err
	}
	if !c.available {
		c.log.Info("read the database owners from qits-deployments", "databases", len(m))
	}
	c.owners, c.readAt, c.available = m, time.Now(), true
	return nil
}

// Run refreshes the map now and then every interval, until ctx ends.
func (c *Cache) Run(ctx context.Context, interval time.Duration) {
	if c.src == nil {
		return
	}
	if err := c.Refresh(ctx); err != nil {
		c.log.Warn("cannot read the database owners from qits-deployments; labelling databases with '-'", "error", err)
	}
	t := time.NewTicker(interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			_ = c.Refresh(ctx)
		}
	}
}
