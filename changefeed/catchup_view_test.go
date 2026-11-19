package changefeed

import (
	"encoding/hex"
	"errors"
	"log/slog"
	"testing"

	"github.com/cplieger/bolttable"
)

// joinFixture is a feed over one source whose jobs kind answers each job
// joined with its owner, a silent table the view reads in the catch-up's
// transaction.
type joinFixture struct {
	*fixture
	live   *bolttable.Live
	jobs   *bolttable.Table[[]byte, row]
	owners *bolttable.Table[[]byte, row]
	// heads is the head of each transaction a view call ran in.
	heads []uint64
}

var errJoinRefused = errors.New("join refused")

func newJoinFixture(t *testing.T) *joinFixture {
	t.Helper()
	schema := bolttable.NewSchema("store")
	ns := namespace(t, schema)
	jf := &joinFixture{jobs: declare(t, ns, 0x01, "jobs", false), owners: declare(t, ns, 0x02, "owners", true)}
	view := func(tx *bolttable.ReadTx, k []byte, r *row) (row, error) {
		if tx == nil {
			return row{}, errors.New("no transaction")
		}
		if string(k) == "bad" {
			return row{}, errJoinRefused
		}
		head, err := tx.Rev()
		if err != nil {
			return row{}, err
		}
		jf.heads = append(jf.heads, head)
		owner, _, err := jf.owners.Get(tx, k)
		return row{Name: r.Name + "@" + owner.Name}, err
	}
	logs := &logBuffer{}
	feed, err := newTestFeed(engineConfig{
		sources: []sourceSpec{logged(Source{Name: "store", Schema: schema, Kinds: []Kind{Rows("jobs", jf.jobs, keyString, view)}})},
		views:   []viewSpec{{kinds: []string{"jobs"}}},
		logger:  slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	jf.fixture = &fixture{feed: feed, logs: logs}
	jf.live = jf.open(t, "store", schema, bolttable.Options{Retention: 100})
	return jf
}

func TestRowsViewReadsInCatchUpTransaction(t *testing.T) {
	jf := newJoinFixture(t)
	update(t, jf.live, func(tx *bolttable.Tx) error {
		if err := jf.owners.Put(tx, []byte("a"), &row{Name: "ann"}); err != nil {
			return err
		}
		return jf.jobs.Put(tx, []byte("a"), &row{Name: "build"})
	})
	a := jf.catchUp(t, 0, "store", 0)
	if got := a.upserts["jobs"]; len(got) != 1 || got[0] != (row{Name: "build@ann"}) {
		t.Fatalf("jobs upserts = %v, want the job joined with its owner, build@ann", got)
	}
	if len(jf.heads) != 1 || jf.heads[0] != 1 {
		t.Errorf("heads the view read at = %v, want [1], the catch-up's own head", jf.heads)
	}
}

func TestRowsViewErrorFailsCatchUp(t *testing.T) {
	jf := newJoinFixture(t)
	update(t, jf.live, func(tx *bolttable.Tx) error {
		if err := jf.jobs.Put(tx, []byte("ok"), &row{Name: "ok"}); err != nil {
			return err
		}
		return jf.jobs.Put(tx, []byte("bad"), &row{Name: "bad"})
	})
	a, err := jf.feed.catchUp(t.Context(), 0, &catchUpRequest{source: "store", epoch: jf.feed.stateOf(t, 0, "store").epoch})
	if !errors.Is(err, errJoinRefused) {
		t.Fatalf("catch-up = %+v, %v; want the view's error", a, err)
	}
	if a.upserts != nil || a.full {
		t.Errorf("answer beside the error = %+v, want none", a)
	}
	subject := hex.EncodeToString(jf.jobs.Subject([]byte("bad")))
	if n := jf.logs.count("level=ERROR", "kind=jobs", "subject="+subject); n != 1 {
		t.Errorf("ERROR lines naming the kind and subject %s = %d, want 1; log:\n%s", subject, n, jf.logs)
	}
}
