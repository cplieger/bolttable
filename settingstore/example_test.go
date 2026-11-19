package settingstore

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/cplieger/bolttable"
)

// mediaSettings is a one-section settings document.
type mediaSettings struct {
	Library mediaLibrary `json:"library"`
}

type mediaLibrary struct {
	Root    string `json:"root"`
	Workers int    `json:"workers"`
}

// scanPlan is product state derived from the settings, beside the tag of
// the document it was derived from.
type scanPlan struct {
	Tag     string `json:"tag"`
	Workers int    `json:"workers"`
}

var (
	mediaSchema = bolttable.NewSchema("media")
	mediaNS     = bolttable.Must(mediaSchema.Namespace("media"))
	scanPlans   = bolttable.Must(bolttable.Define(mediaNS, 1, "scan_plan", stringKey{}, bolttable.JSON[scanPlan](1), bolttable.TableOptions{}))
)

// planScans recomputes the scan plan from doc alone in one product
// transaction, writing nothing when the plan was derived at rev already,
// and answers the plan, which the save that waited for the run carries.
func planScans(product *bolttable.Live) func(context.Context, *mediaSettings, *mediaSettings, tag, map[string]time.Time) (scanPlan, error) {
	return func(ctx context.Context, doc, _ *mediaSettings, rev tag, _ map[string]time.Time) (scanPlan, error) {
		plan := scanPlan{Tag: rev.String(), Workers: doc.Library.Workers}
		err := product.Update(ctx, func(tx *bolttable.Tx) error {
			stored, _, err := scanPlans.Get(tx.Read(), "plan")
			if err != nil || stored.Tag == plan.Tag {
				return err
			}
			return scanPlans.Put(tx, "plan", &plan)
		})
		return plan, err
	}
}

func Example() {
	dir, err := os.MkdirTemp("", "settingstore-example")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	settings, err := bolttable.NewLive(filepath.Join(dir, "settings.db"), FileSchema(), bolttable.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = settings.Close() }()
	product, err := bolttable.NewLive(filepath.Join(dir, "media.db"), mediaSchema, bolttable.Options{})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = product.Close() }()

	// The store registers its hooks before either handle's first Open.
	s, err := open(&engineConfig[mediaSettings]{
		app: "Media", name: "settings", kind: "settings", source: "settings", version: 1,
		defaults: func() mediaSettings { return mediaSettings{Library: mediaLibrary{Root: "/media", Workers: 2}} },
		sections: []sectionSpec[mediaSettings]{{
			name: "library",
			validate: func(_ context.Context, _ *bolttable.ReadTx, next, _ *mediaSettings) []fieldError {
				if next.Library.Workers < 1 {
					return []fieldError{{Path: "library.workers", Code: "range", Message: "at least 1"}}
				}
				return nil
			},
		}},
		live:   settings,
		derive: deriveOf(product, planScans(product), 0),
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.Close(ctx)
	}()
	if err := settings.Open(); err != nil {
		log.Fatal(err)
	}
	if err := product.Open(); err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	read, err := s.read(ctx)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("revision %d: %s\n", read.Revision, read.Document)

	// A save sends back the tag its section's read answered.
	held := read.Revisions["library"]
	saved, err := s.save(ctx, &saveRequest{Section: "library", Value: jsontext.Value(`{"root":"/media","workers":8}`), IfMatch: held})
	if err != nil {
		log.Fatal(err)
	}
	fmt.Printf("revision %d, derive_pending %t: %s\n", saved.Revision, saved.DerivePending, saved.Document)
	if plan, ok := saved.derived.(scanPlan); ok {
		fmt.Printf("scan plan: %d workers\n", plan.Workers)
	}

	// A form still holding the old tag is stale, and a refused value is
	// answered by path.
	_, err = s.save(ctx, &saveRequest{Section: "library", Value: jsontext.Value(`{"root":"/media","workers":4}`), IfMatch: held})
	fmt.Println(err)
	_, err = s.save(ctx, &saveRequest{Section: "library", Value: jsontext.Value(`{"root":"/media","workers":0}`), IfMatch: saved.Revisions["library"]})
	fmt.Println(err)
	// Output:
	// revision 1: {"library":{"root":"/media","workers":2}}
	// revision 2, derive_pending false: {"library":{"root":"/media","workers":8}}
	// scan plan: 8 workers
	// settingstore: stale_version
	// settingstore: settings_invalid: library.workers range
}
