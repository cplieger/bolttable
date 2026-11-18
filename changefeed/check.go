package changefeed

import (
	"bytes"
	"errors"
	"fmt"
	"slices"

	"github.com/cplieger/go/sse/v2/feedwire"
)

// maxKinds bounds the kinds of every source together: a changed frame, a
// listening frame and a kinds query each name at most 64.
const maxKinds = 64

// checkSources refuses, in one joined error, every source and kind the feed
// could not announce.
func checkSources(sources []sourceSpec) error {
	var errs []error
	seenSource := map[string]struct{}{}
	kindSource := map[string]string{}
	total := 0
	for i := range sources {
		s := &sources[i]
		if !feedwire.ValidSource(s.Name) {
			errs = append(errs, fmt.Errorf("changefeed: source name %q is not a lowercase letter then at most 31 lowercase letters, digits or underscores", s.Name))
		}
		if _, dup := seenSource[s.Name]; dup {
			errs = append(errs, fmt.Errorf("changefeed: source %q declared twice", s.Name))
		}
		seenSource[s.Name] = struct{}{}
		if s.logged {
			errs = append(errs, checkLogged(&s.Source)...)
		}
		names := s.kindNames()
		total += len(names)
		errs = append(errs, checkKindNames(s.Name, names, kindSource)...)
	}
	if total > maxKinds {
		errs = append(errs, fmt.Errorf("changefeed: %d kinds, more than %d", total, maxKinds))
	}
	return errors.Join(errs...)
}

// checkKindNames refuses a kind name outside the grammar and one already in
// kindSource, the kinds of the sources before this one.
func checkKindNames(source string, names []string, kindSource map[string]string) []error {
	var errs []error
	for _, name := range names {
		if !feedwire.ValidKind(name) {
			errs = append(errs, fmt.Errorf("changefeed: kind name %q of source %q is not 1 to 32 lowercase letters, digits or underscores", name, source))
		}
		if other, dup := kindSource[name]; dup {
			errs = append(errs, fmt.Errorf("changefeed: kind %q declared twice, in sources %q and %q", name, other, source))
			continue
		}
		kindSource[name] = source
	}
	return errs
}

// kindNames lists a logged source's kinds or an unlogged source's parts.
func (s *sourceSpec) kindNames() []string {
	if !s.logged {
		return s.parts
	}
	names := make([]string, len(s.Kinds))
	for i, k := range s.Kinds {
		names[i] = k.claims().name
	}
	return names
}

// claimSet is one logged source's claims, each owned by one kind.
type claimSet struct {
	source     string
	recorded   []byte
	tables     map[byte]string
	marks      map[string]string
	synthetics []syntheticClaim
	errs       []error
}

type syntheticClaim struct {
	kind   string
	prefix []byte
}

// checkLogged refuses a logged source's schema and claims: two kinds on one
// table, one mark or overlapping synthetic prefixes, a claim on a table the
// schema records no subject for, and a recorded table no kind claims.
func checkLogged(s *Source) []error {
	if s.Schema == nil {
		return []error{fmt.Errorf("changefeed: source %q has no schema", s.Name)}
	}
	c := &claimSet{source: s.Name, recorded: s.Schema.Prefixes(), tables: map[byte]string{}, marks: map[string]string{}}
	for _, k := range s.Kinds {
		c.claim(k.claims())
	}
	for _, p := range c.recorded {
		if _, ok := c.tables[p]; !ok {
			c.errs = append(c.errs, fmt.Errorf("changefeed: table prefix 0x%02x of source %q has no kind", p, s.Name))
		}
	}
	return c.errs
}

func (c *claimSet) claim(k *kindSpec) {
	if k.fault != "" {
		c.errs = append(c.errs, fmt.Errorf("changefeed: kind %q: %s", k.name, k.fault))
	}
	for _, p := range k.tables {
		c.claimTable(k.name, p)
	}
	for _, m := range k.marks {
		if other, dup := c.marks[m]; dup && other != k.name {
			c.errs = append(c.errs, fmt.Errorf("changefeed: kinds %q and %q both claim mark %q of source %q", other, k.name, m, c.source))
			continue
		}
		c.marks[m] = k.name
	}
	for _, p := range k.synthetic {
		c.claimSynthetic(k.name, p)
	}
}

func (c *claimSet) claimTable(kind string, p byte) {
	if !slices.Contains(c.recorded, p) {
		c.errs = append(c.errs, fmt.Errorf("changefeed: kind %q claims prefix 0x%02x, which is no non-silent table of source %q", kind, p, c.source))
	}
	if other, dup := c.tables[p]; dup && other != kind {
		c.errs = append(c.errs, fmt.Errorf("changefeed: kinds %q and %q both claim table prefix 0x%02x of source %q", other, kind, p, c.source))
		return
	}
	c.tables[p] = kind
}

func (c *claimSet) claimSynthetic(kind string, p []byte) {
	for _, o := range c.synthetics {
		if o.kind != kind && (bytes.HasPrefix(p, o.prefix) || bytes.HasPrefix(o.prefix, p)) {
			c.errs = append(c.errs, fmt.Errorf("changefeed: kinds %q and %q claim overlapping synthetic prefixes %q and %q of source %q", o.kind, kind, o.prefix, p, c.source))
		}
	}
	c.synthetics = append(c.synthetics, syntheticClaim{kind: kind, prefix: p})
}
