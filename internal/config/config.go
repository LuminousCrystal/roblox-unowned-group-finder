package config

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config holds all runtime options.
type Config struct {
	Start      int64    `yaml:"start" json:"start"`
	End        int64    `yaml:"end" json:"end"`
	Mode       string   `yaml:"mode" json:"mode"`
	Workers    int      `yaml:"workers" json:"workers"`
	Keywords   []string `yaml:"keywords" json:"keywords"`
	Exclude    []string `yaml:"exclude" json:"exclude"`
	MinMembers int      `yaml:"min_members" json:"min_members"`
	Proxies    []string `yaml:"proxies" json:"proxies"`
	Webhook    string   `yaml:"webhook" json:"webhook"`
	Out        string   `yaml:"out" json:"out"`
	Rate       float64  `yaml:"rate" json:"rate"`
	Debug      bool     `yaml:"debug" json:"debug"`
	Fresh      bool     `yaml:"-" json:"-"`
}

// Default returns a sane default config.
func Default() *Config {
	return &Config{
		Start:      1_000_000,
		End:        5_999_999,
		Mode:       "random",
		Workers:    1,
		Rate:       1,
		MinMembers: 1,
		Out:        "./results",
	}
}

// LoadFile reads YAML or JSON based on extension.
func LoadFile(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	cfg := Default()
	ext := strings.ToLower(filepath.Ext(path))
	switch ext {
	case ".yaml", ".yml":
		if err := yaml.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parse yaml: %w", err)
		}
	case ".json":
		if err := json.Unmarshal(data, cfg); err != nil {
			return nil, fmt.Errorf("parse json: %w", err)
		}
	default:
		return nil, fmt.Errorf("unsupported config extension %q", ext)
	}
	return cfg, nil
}

// ParseFlags merges file config (if -config given) with CLI flags.
// CLI flags take precedence over file values.
func ParseFlags(args []string) (*Config, error) {
	fs := flag.NewFlagSet("groupfinder", flag.ContinueOnError)

	var (
		cfgPath    = fs.String("config", "", "path to YAML/JSON config file")
		start      = fs.Int64("start", -1, "start group id")
		end        = fs.Int64("end", -1, "end group id")
		mode       = fs.String("mode", "", "sequential|random")
		workers    = fs.Int("workers", -1, "number of workers")
		keywords   = fs.String("keywords", "", "comma-separated keywords")
		exclude    = fs.String("exclude", "", "comma-separated exclude terms")
		minMembers = fs.Int("min-members", -1, "minimum members")
		proxies    = fs.String("proxies", "", "comma-separated proxy URLs")
		webhook    = fs.String("webhook", "", "webhook URL")
		out        = fs.String("out", "", "output directory override")
		rate       = fs.Float64("rate", 1, "max requests per second")
		debug      = fs.Bool("debug", false, "show errors")
		fresh      = fs.Bool("fresh", false, "forget which IDs were already checked")
	)

	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	cfg := Default()
	if *cfgPath != "" {
		loaded, err := LoadFile(*cfgPath)
		if err != nil {
			return nil, err
		}
		cfg = loaded
	}

	// Apply flag overrides (only when explicitly set).
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "start":
			cfg.Start = *start
		case "end":
			cfg.End = *end
		case "mode":
			cfg.Mode = *mode
		case "workers":
			cfg.Workers = *workers
		case "keywords":
			cfg.Keywords = splitCSV(*keywords)
		case "exclude":
			cfg.Exclude = splitCSV(*exclude)
		case "min-members":
			cfg.MinMembers = *minMembers
		case "proxies":
			cfg.Proxies = splitCSV(*proxies)
		case "webhook":
			cfg.Webhook = *webhook
		case "out":
			cfg.Out = *out
		case "rate":
			cfg.Rate = *rate
		case "debug":
			cfg.Debug = *debug
		case "fresh":
			cfg.Fresh = *fresh
		}
	})

	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg, nil
}

// Validate checks invariants.
func (c *Config) Validate() error {
	if c.Start < 0 || c.End < 0 {
		return errors.New("start/end must be non-negative")
	}
	if c.End < c.Start {
		return errors.New("end must be >= start")
	}
	if c.Mode != "sequential" && c.Mode != "random" {
		return fmt.Errorf("invalid mode %q (want sequential|random)", c.Mode)
	}
	if c.Workers < 1 {
		return errors.New("workers must be >= 1")
	}
	if c.Rate <= 0 {
		return errors.New("rate must be above 0")
	}
	if c.Workers > 64 {
		c.Workers = 64
	}
	return nil
}

// ResolveOutDir returns a writable output directory, defaulting to UserCacheDir.
func (c *Config) ResolveOutDir() (string, error) {
	if c.Out != "" {
		return c.Out, os.MkdirAll(c.Out, 0o755)
	}
	base, err := os.UserCacheDir()
	if err != nil {
		return "", fmt.Errorf("user cache dir: %w", err)
	}
	dir := filepath.Join(base, "groupfinder")
	return dir, os.MkdirAll(dir, 0o755)
}

func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if t := strings.TrimSpace(p); t != "" {
			out = append(out, t)
		}
	}
	return out
}
