// Package config loads and validates the broker configuration.
package config

import (
	"bufio"
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"regexp"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// Duration is a time.Duration that unmarshals from strings such as "10m".
type Duration struct{ time.Duration }

// UnmarshalYAML implements yaml.Unmarshaler.
func (d *Duration) UnmarshalYAML(n *yaml.Node) error {
	var s string
	if err := n.Decode(&s); err != nil {
		return err
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("invalid duration %q: %w", s, err)
	}
	d.Duration = v
	return nil
}

// Config is the broker configuration.
type Config struct {
	// Listen is the address of the lease API, e.g. ":8480".
	Listen string `yaml:"listen"`
	// TLS enables HTTPS for the lease API. Strongly recommended: lease
	// responses carry JIT runner credentials.
	TLS *TLS `yaml:"tls"`
	// TokensFile lists slot tokens as "<name> <sha256-hex>" lines.
	TokensFile string `yaml:"tokens_file"`
	// StateFile persists active leases across broker restarts.
	StateFile string `yaml:"state_file"`
	// GitHubURL is the GitHub base URL (default https://github.com).
	GitHubURL string `yaml:"github_url"`
	// App is the GitHub App installed in the organizations (an org may
	// override it with its own github_app).
	App App `yaml:"github_app"`
	// IdleTimeout is how long a leased runner may stay without a job before
	// it is revoked, provided its organization has no more work queued.
	IdleTimeout Duration `yaml:"idle_timeout"`
	// AgingPerMinute adds this many priority points to an organization for
	// every minute its oldest queued job has been waiting. 0 = strict priority.
	AgingPerMinute float64 `yaml:"aging_per_minute"`
	// MaxCapacity is the capacity hint sent to GitHub per scale set when the
	// organization has no explicit max.
	MaxCapacity int `yaml:"max_capacity"`

	Pools []Pool `yaml:"pools"`
	Orgs  []Org  `yaml:"orgs"`
}

// TLS holds the server certificate for the lease API.
type TLS struct {
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
}

// App is the GitHub App used for every organization.
type App struct {
	ClientID       string `yaml:"client_id"`
	PrivateKeyFile string `yaml:"private_key_file"`
}

// Pool is a class of slots (e.g. "generic", "build"). Every organization gets
// one runner scale set per pool; workflows target it with
// `runs-on: <scale_set_name>`.
type Pool struct {
	Name          string   `yaml:"name"`
	ScaleSetName  string   `yaml:"scale_set_name"`
	Labels        []string `yaml:"labels"`
	DisableUpdate *bool    `yaml:"disable_update"`
	// WorkFolder is the runner work directory baked into the JIT config
	// (default: the runner's "_work"). A pool with slots_of inherits it from
	// its parent when empty.
	WorkFolder string `yaml:"work_folder"`
	// SlotsOf makes this a sub-pool: it has no slots of its own and borrows
	// free slots of the named pool. Together with Max it caps how many jobs
	// of one kind (e.g. heavy end-to-end tests) run at once without
	// reserving any slot for them.
	SlotsOf string `yaml:"slots_of"`
	// Max runners of this pool at once, summed over all organizations
	// (0 = unlimited).
	Max int `yaml:"max"`
}

// Org is a GitHub organization served by the pool.
type Org struct {
	Name           string `yaml:"name"`
	InstallationID int64  `yaml:"installation_id"`
	// Priority: higher wins when a slot frees up.
	Priority int `yaml:"priority"`
	// RunnerGroup the scale sets are created in ("default" if empty).
	RunnerGroup string `yaml:"runner_group"`
	// MinReserved: while the org runs fewer runners than this (per pool),
	// it goes first in the queue regardless of priority. Running jobs of
	// other organizations are never interrupted.
	MinReserved int `yaml:"min_reserved"`
	// Max runners per pool for this org (0 = unlimited).
	Max int `yaml:"max"`
	// Pools this org may use (empty = all).
	Pools []string `yaml:"pools"`
	// App overrides github_app for this org (e.g. one App per organization).
	App *App `yaml:"github_app"`
}

// AppFor returns the GitHub App credentials used for the org.
func (c *Config) AppFor(o Org) App {
	if o.App != nil {
		return *o.App
	}
	return c.App
}

// UsesPool reports whether the org is allowed to use the pool.
func (o Org) UsesPool(pool string) bool {
	if len(o.Pools) == 0 {
		return true
	}
	for _, p := range o.Pools {
		if p == pool {
			return true
		}
	}
	return false
}

var nameRe = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$`)

// Load reads, defaults and validates the configuration file.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	return Parse(raw)
}

// Parse decodes, defaults and validates the configuration.
func Parse(raw []byte) (*Config, error) {
	var c Config
	dec := yaml.NewDecoder(bytes.NewReader(raw))
	dec.KnownFields(true)
	if err := dec.Decode(&c); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}
	c.defaults()
	if err := c.Validate(); err != nil {
		return nil, err
	}
	return &c, nil
}

func (c *Config) defaults() {
	if c.Listen == "" {
		c.Listen = ":8480"
	}
	if c.GitHubURL == "" {
		c.GitHubURL = "https://github.com"
	}
	c.GitHubURL = strings.TrimRight(c.GitHubURL, "/")
	if c.IdleTimeout.Duration == 0 {
		c.IdleTimeout.Duration = 10 * time.Minute
	}
	if c.MaxCapacity == 0 {
		c.MaxCapacity = 64
	}
	for i := range c.Pools {
		if c.Pools[i].ScaleSetName == "" {
			c.Pools[i].ScaleSetName = c.Pools[i].Name
		}
		if c.Pools[i].SlotsOf != "" && c.Pools[i].WorkFolder == "" {
			if parent, ok := c.Pool(c.Pools[i].SlotsOf); ok {
				c.Pools[i].WorkFolder = parent.WorkFolder
			}
		}
	}
}

// Validate checks the configuration for consistency.
func (c *Config) Validate() error {
	var errs []error
	if c.TokensFile == "" {
		errs = append(errs, errors.New("tokens_file is required"))
	}
	if c.TLS != nil && (c.TLS.CertFile == "" || c.TLS.KeyFile == "") {
		errs = append(errs, errors.New("tls requires cert_file and key_file"))
	}
	if c.AgingPerMinute < 0 {
		errs = append(errs, errors.New("aging_per_minute must be >= 0"))
	}
	if len(c.Pools) == 0 {
		errs = append(errs, errors.New("at least one pool is required"))
	}
	if len(c.Orgs) == 0 {
		errs = append(errs, errors.New("at least one org is required"))
	}
	pools := map[string]bool{}
	for _, p := range c.Pools {
		if !nameRe.MatchString(p.Name) {
			errs = append(errs, fmt.Errorf("pool name %q is invalid", p.Name))
		}
		if pools[p.Name] {
			errs = append(errs, fmt.Errorf("pool %q defined twice", p.Name))
		}
		pools[p.Name] = true
		if p.Max < 0 {
			errs = append(errs, fmt.Errorf("pool %q: max must be >= 0", p.Name))
		}
	}
	for _, p := range c.Pools {
		if p.SlotsOf == "" {
			continue
		}
		parent, ok := c.Pool(p.SlotsOf)
		switch {
		case !ok:
			errs = append(errs, fmt.Errorf("pool %q: slots_of: unknown pool %q", p.Name, p.SlotsOf))
		case parent.SlotsOf != "":
			errs = append(errs, fmt.Errorf("pool %q: slots_of must name a pool with its own slots, %q is a sub-pool", p.Name, p.SlotsOf))
		}
	}
	orgs := map[string]bool{}
	for _, o := range c.Orgs {
		if !nameRe.MatchString(o.Name) {
			errs = append(errs, fmt.Errorf("org name %q is invalid", o.Name))
		}
		if orgs[o.Name] {
			errs = append(errs, fmt.Errorf("org %q defined twice", o.Name))
		}
		orgs[o.Name] = true
		if a := c.AppFor(o); a.ClientID == "" || a.PrivateKeyFile == "" {
			errs = append(errs, fmt.Errorf("org %q: github_app.client_id and github_app.private_key_file are required (globally or per org)", o.Name))
		}
		if o.InstallationID == 0 {
			errs = append(errs, fmt.Errorf("org %q: installation_id is required", o.Name))
		}
		if o.Max < 0 || o.MinReserved < 0 {
			errs = append(errs, fmt.Errorf("org %q: max and min_reserved must be >= 0", o.Name))
		}
		if o.Max > 0 && o.MinReserved > o.Max {
			errs = append(errs, fmt.Errorf("org %q: min_reserved > max", o.Name))
		}
		for _, p := range o.Pools {
			if !pools[p] {
				errs = append(errs, fmt.Errorf("org %q: unknown pool %q", o.Name, p))
			}
		}
	}
	return errors.Join(errs...)
}

// Pool returns the pool with the given name.
func (c *Config) Pool(name string) (Pool, bool) {
	for _, p := range c.Pools {
		if p.Name == name {
			return p, true
		}
	}
	return Pool{}, false
}

// SlotPool is the pool whose slots serve pool name (itself for a regular
// pool, the parent for a sub-pool).
func (c *Config) SlotPool(name string) string {
	if p, ok := c.Pool(name); ok && p.SlotsOf != "" {
		return p.SlotsOf
	}
	return name
}

// Org returns the org with the given name.
func (c *Config) Org(name string) (Org, bool) {
	for _, o := range c.Orgs {
		if o.Name == name {
			return o, true
		}
	}
	return Org{}, false
}

// Token is a slot credential: a name and the SHA-256 of its secret.
type Token struct {
	Name string
	Hash [32]byte
}

// LoadTokens reads "<name> <sha256-hex>" lines; '#' starts a comment.
func LoadTokens(path string) ([]Token, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Token
	sc := bufio.NewScanner(f)
	line := 0
	for sc.Scan() {
		line++
		s := strings.TrimSpace(sc.Text())
		if i := strings.IndexByte(s, '#'); i >= 0 {
			s = strings.TrimSpace(s[:i])
		}
		if s == "" {
			continue
		}
		fields := strings.Fields(s)
		if len(fields) != 2 {
			return nil, fmt.Errorf("%s:%d: expected \"<name> <sha256-hex>\"", path, line)
		}
		b, err := hex.DecodeString(fields[1])
		if err != nil || len(b) != 32 {
			return nil, fmt.Errorf("%s:%d: invalid sha256 hex", path, line)
		}
		var t Token
		t.Name = fields[0]
		copy(t.Hash[:], b)
		out = append(out, t)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%s: no tokens", path)
	}
	return out, nil
}
