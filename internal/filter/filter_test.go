package filter

import "testing"

func TestSubstringAndWordBoundary(t *testing.T) {
	must := func(m MatchMode, raw string) *Pattern {
		p, err := NewPattern(raw, m)
		if err != nil {
			t.Fatalf("compile %q: %v", raw, err)
		}
		return p
	}

	cases := []struct {
		name    string
		mode    MatchMode
		pattern string
		text    string
		want    bool
	}{
		{"substring_hit", MatchSubstring, "trade", "Trade Hub", true},
		{"substring_miss", MatchSubstring, "trade", "Gaming Hub", false},
		{"substring_case", MatchSubstring, "MM2", "mm2 traders", true},
		{"word_hit", MatchWord, "trade", "we trade skins", true},
		{"word_miss_embedded", MatchWord, "trade", "traders unite", false},
		{"word_edge_start", MatchWord, "free", "free stuff", true},
		{"word_edge_end", MatchWord, "free", "stuff free", true},
		{"word_punct", MatchWord, "mm2", "mm2-trading", true},
		{"word_underscore", MatchWord, "mm2", "mm2_trading", false},
		{"regex_hit", MatchRegex, `(?i)trade\d+`, "Trade42", true},
		{"regex_miss", MatchRegex, `(?i)trade\d+`, "TradeXX", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := must(tc.mode, tc.pattern)
			if got := p.MatchOriginal(tc.text); got != tc.want {
				t.Fatalf("MatchOriginal(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

func TestMatchRules(t *testing.T) {
	f, err := New(FilterConfig{
		Allow:        []string{"trade", "mm2"},
		AllowMode:    MatchWord,
		Deny:         []string{"giveaway"},
		DenyMode:     MatchSubstring,
		MinMembers:   10,
		MaxMembers:   1000,
		RequireOwner: true,
		RequireOpen:  true,
		SkipLocked:   true,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	owner := &Owner{ID: 42, Username: "someone"}
	cases := []struct {
		name string
		g    Group
		want bool
	}{
		{
			name: "all_ok",
			g: Group{
				ID: 1, Name: "Trade Hub", Members: 100,
				Owner: owner, PublicEntryAllowed: true, IsLocked: false,
			},
			want: true,
		},
		{
			name: "deny_wins",
			g: Group{
				ID: 2, Name: "Trade Hub Giveaway", Members: 100,
				Owner: owner, PublicEntryAllowed: true,
			},
			want: false,
		},
		{
			name: "too_small",
			g: Group{
				ID: 3, Name: "Trade Hub", Members: 5,
				Owner: owner, PublicEntryAllowed: true,
			},
			want: false,
		},
		{
			name: "too_big",
			g: Group{
				ID: 4, Name: "Trade Hub", Members: 5000,
				Owner: owner, PublicEntryAllowed: true,
			},
			want: false,
		},
		{
			name: "no_owner",
			g: Group{
				ID: 5, Name: "Trade Hub", Members: 100,
				Owner: nil, PublicEntryAllowed: true,
			},
			want: false,
		},
		{
			name: "closed_entry",
			g: Group{
				ID: 6, Name: "Trade Hub", Members: 100,
				Owner: owner, PublicEntryAllowed: false,
			},
			want: false,
		},
		{
			name: "locked",
			g: Group{
				ID: 7, Name: "Trade Hub", Members: 100,
				Owner: owner, PublicEntryAllowed: true, IsLocked: true,
			},
			want: false,
		},
		{
			name: "no_allow_hit",
			g: Group{
				ID: 8, Name: "Gaming Hub", Members: 100,
				Owner: owner, PublicEntryAllowed: true,
			},
			want: false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := f.Match(tc.g); got != tc.want {
				t.Fatalf("Match = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestDescriptionOptional(t *testing.T) {
	f, _ := New(FilterConfig{
		Allow:     []string{"rare"},
		AllowMode: MatchWord,
		MatchDesc: true,
	})
	g := Group{ID: 1, Name: "Group", Description: "We sell rare items"}
	if !f.Match(g) {
		t.Fatalf("expected match on description")
	}
	f2, _ := New(FilterConfig{
		Allow:     []string{"rare"},
		AllowMode: MatchWord,
		MatchDesc: false,
	})
	if f2.Match(g) {
		t.Fatalf("expected no match when MatchDesc is false")
	}
}

func TestEmptyAllowAcceptsAll(t *testing.T) {
	f, err := New(FilterConfig{MinMembers: 1})
	if err != nil {
		t.Fatal(err)
	}
	if !f.Match(Group{ID: 1, Name: "Anything", Members: 1}) {
		t.Fatalf("empty allow list should accept")
	}
}
