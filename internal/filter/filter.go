package filter

import (
	"fmt"
	"regexp"
	"strings"
)

// Group is the minimal representation of a Roblox group.
// Fields mirror the /v1/groups/{id} JSON payload.
type Group struct {
	ID                 int64  `json:"id"`
	Name               string `json:"name"`
	Description        string `json:"description,omitempty"`
	Members            int    `json:"memberCount"`
	Owner              *Owner `json:"owner,omitempty"`
	PublicEntryAllowed bool   `json:"publicEntryAllowed"`
	IsLocked           bool   `json:"isLocked"`
}

// Owner mirrors the nested owner object.
type Owner struct {
	ID               int64  `json:"id"`
	Username         string `json:"username"`
	DisplayName      string `json:"displayName,omitempty"`
	HasVerifiedBadge bool   `json:"hasVerifiedBadge,omitempty"`
}

// MatchMode enumerates how a keyword pattern is matched.
type MatchMode int

const (
	MatchSubstring MatchMode = iota // case-insensitive substring
	MatchWord                       // case-insensitive word-boundary
	MatchRegex                      // compiled regex
)

// Pattern is a single allow/deny rule.
type Pattern struct {
	Raw    string
	Mode   MatchMode
	re     *regexp.Regexp
	Needle string // lowercased for substring/word
}

// NewPattern compiles a pattern according to mode.
func NewPattern(raw string, mode MatchMode) (*Pattern, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, fmt.Errorf("empty pattern")
	}
	p := &Pattern{Raw: raw, Mode: mode}
	switch mode {
	case MatchSubstring, MatchWord:
		p.Needle = strings.ToLower(raw)
	case MatchRegex:
		re, err := regexp.Compile(raw)
		if err != nil {
			return nil, fmt.Errorf("bad regex %q: %w", raw, err)
		}
		p.re = re
	}
	return p, nil
}

// Match reports whether haystack (already lowercased) satisfies the pattern.
// For regex, the caller passes the original-case string via MatchOriginal.
func (p *Pattern) MatchLower(haystackLower string) bool {
	switch p.Mode {
	case MatchSubstring:
		return strings.Contains(haystackLower, p.Needle)
	case MatchWord:
		return containsWord(haystackLower, p.Needle)
	case MatchRegex:
		return p.re.MatchString(haystackLower)
	}
	return false
}

// MatchOriginal applies the pattern to text with original casing (regex needs it).
func (p *Pattern) MatchOriginal(text string) bool {
	switch p.Mode {
	case MatchSubstring, MatchWord:
		return p.MatchLower(strings.ToLower(text))
	case MatchRegex:
		return p.re.MatchString(text)
	}
	return false
}

// containsWord reports whether needle appears in haystack bounded by
// non-word characters (ASCII alnum/underscore = word chars).
func containsWord(haystack, needle string) bool {
	if needle == "" {
		return false
	}
	idx := 0
	for {
		i := strings.Index(haystack[idx:], needle)
		if i < 0 {
			return false
		}
		i += idx
		leftOK := i == 0 || !isWordByte(haystack[i-1])
		end := i + len(needle)
		rightOK := end >= len(haystack) || !isWordByte(haystack[end])
		if leftOK && rightOK {
			return true
		}
		idx = i + 1
		if idx >= len(haystack) {
			return false
		}
	}
}

func isWordByte(b byte) bool {
	return (b >= 'a' && b <= 'z') ||
		(b >= 'A' && b <= 'Z') ||
		(b >= '0' && b <= '9') ||
		b == '_'
}

// Filter enforces allow/deny patterns and structural rules.
type Filter struct {
	Allow          []*Pattern
	Deny           []*Pattern
	MinMembers     int
	MaxMembers     int // 0 means no upper bound
	RequireOwner   bool
	RequireNoOwner bool
	RequireOpen    bool // PublicEntryAllowed must be true
	SkipLocked     bool // reject IsLocked
	MatchDesc      bool // if true, match Description too (default: Name only)
}

// FilterConfig is the caller-facing config; compile patterns once.
type FilterConfig struct {
	Allow          []string
	AllowMode      MatchMode
	Deny           []string
	DenyMode       MatchMode
	MinMembers     int
	MaxMembers     int
	RequireOwner   bool
	RequireNoOwner bool
	RequireOpen    bool
	SkipLocked     bool
	MatchDesc      bool
}

// New builds a Filter from FilterConfig.
func New(cfg FilterConfig) (*Filter, error) {
	f := &Filter{
		MinMembers:     cfg.MinMembers,
		MaxMembers:     cfg.MaxMembers,
		RequireOwner:   cfg.RequireOwner,
		RequireNoOwner: cfg.RequireNoOwner,
		RequireOpen:    cfg.RequireOpen,
		SkipLocked:     cfg.SkipLocked,
		MatchDesc:      cfg.MatchDesc,
	}
	for _, raw := range cfg.Allow {
		p, err := NewPattern(raw, cfg.AllowMode)
		if err != nil {
			return nil, fmt.Errorf("allow %q: %w", raw, err)
		}
		f.Allow = append(f.Allow, p)
	}
	for _, raw := range cfg.Deny {
		p, err := NewPattern(raw, cfg.DenyMode)
		if err != nil {
			return nil, fmt.Errorf("deny %q: %w", raw, err)
		}
		f.Deny = append(f.Deny, p)
	}
	return f, nil
}

// Match reports whether g satisfies all rules.
func (f *Filter) Match(g Group) bool {
	if g.ID <= 0 {
		return false
	}
	if g.Members < f.MinMembers {
		return false
	}
	if f.MaxMembers > 0 && g.Members > f.MaxMembers {
		return false
	}
	if f.RequireOwner && (g.Owner == nil || g.Owner.ID == 0) {
		return false
	}
	if f.RequireNoOwner && g.Owner != nil {
		return false
	}
	if f.RequireOpen && !g.PublicEntryAllowed {
		return false
	}
	if f.SkipLocked && g.IsLocked {
		return false
	}

	fields := []string{g.Name}
	if f.MatchDesc {
		fields = append(fields, g.Description)
	}

	for _, d := range f.Deny {
		for _, fld := range fields {
			if d.MatchOriginal(fld) {
				return false
			}
		}
	}

	if len(f.Allow) == 0 {
		return true
	}
	for _, a := range f.Allow {
		for _, fld := range fields {
			if a.MatchOriginal(fld) {
				return true
			}
		}
	}
	return false
}
