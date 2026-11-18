package changefeed

// Feed announces the commits of its sources on one stream hub per view.
type Feed struct {
	sources []sourceSpec
}

// engineConfig is what the feed is built from: its sources in the table's
// order.
type engineConfig struct {
	sources []sourceSpec
}

// sourceSpec is one source of the feed: a logged source's Source, or an
// unlogged source's name and parts.
type sourceSpec struct {
	Source
	parts  []string
	logged bool
}

func logged(s Source) sourceSpec { return sourceSpec{Source: s, logged: true} }

func unlogged(name string, parts ...string) sourceSpec {
	return sourceSpec{Name: name, parts: parts}
}

func newFeed(c engineConfig) (*Feed, error) {
	if err := checkSources(c.sources); err != nil {
		return nil, err
	}
	return &Feed{sources: c.sources}, nil
}
