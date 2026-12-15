package boltwire_test

import (
	"maps"
	"net/http"
	"slices"
	"testing"

	"github.com/cplieger/bolttable/boltwire"
	"github.com/cplieger/go/errcode"
	"github.com/cplieger/go/httpwire"
	"github.com/cplieger/go/sse/v3"
)

// codeSetArm is one adapter package's part of the app's catalog: its bundle
// and the rows each of the app's two tables mounts from it, every other row
// of the bundle skipped.
type codeSetArm struct {
	adapter func(t *testing.T) *httpwire.Adapter
	product []string
	admin   []string
}

// codeSetArms holds one arm per adapter package, keyed by the bundle's Name.
var codeSetArms = map[string]codeSetArm{
	"boltwire": {adapter: func(*testing.T) *httpwire.Adapter { return boltwire.Adapter() }},
}

// testStepUp is the one refusal code of the test guard, which refuses a
// session that has not stepped up on a row asking RecentAuth. It stands in
// for an app's guard, so no guard library's set enters this test.
const testStepUp errcode.Code = "test_step_up"

// testGuardSpecs is the test guard's code set, as an app passes its guard's.
func testGuardSpecs() map[errcode.Code]httpwire.Spec {
	return map[errcode.Code]httpwire.Spec{testStepUp: {
		Status: http.StatusForbidden, NoEffect: true, PreLookup: true,
		Remediation: "Sign in again, then retry.",
	}}
}

// testGuardCodes are the codes the test guard answers on a row of a.
func testGuardCodes(a httpwire.Access) []errcode.Code {
	if a.RecentAuth != 0 {
		return []errcode.Code{testStepUp}
	}
	return nil
}

// TestEveryCodeSet builds the catalog an app serving every bolttable adapter
// builds, over httpwire's built-ins with sse's set and the test guard's,
// and derives the product and admin tables on it, each listing every
// adapter. A code two sets give, or a row's code no set lists, fails Derive.
func TestEveryCodeSet(t *testing.T) {
	cat, err := httpwire.NewCatalog(httpwire.PlainSpecs(sse.CodeSpecs()), testGuardSpecs())
	if err != nil {
		t.Fatalf("NewCatalog: %v", err)
	}
	adapters := map[string]*httpwire.Adapter{}
	for _, name := range slices.Sorted(maps.Keys(codeSetArms)) {
		a := codeSetArms[name].adapter(t)
		if a.Name != name {
			t.Fatalf("arm %q: the bundle is named %q", name, a.Name)
		}
		adapters[name] = a
	}
	tables := map[string]func(codeSetArm) []string{
		"product": func(arm codeSetArm) []string { return arm.product },
		"admin":   func(arm codeSetArm) []string { return arm.admin },
	}
	for _, table := range slices.Sorted(maps.Keys(tables)) {
		t.Run(table, func(t *testing.T) {
			tb := &httpwire.Table{Prefix: "/api", Catalog: cat}
			for _, name := range slices.Sorted(maps.Keys(adapters)) {
				tb.Adapters = append(tb.Adapters, use(adapters[name], tables[table](codeSetArms[name])))
			}
			if _, err := httpwire.Derive(tb, testGuardCodes); err != nil {
				t.Fatalf("Derive: %v", err)
			}
		})
	}
}

// use lists a in a table mounting the named rows and skipping every other
// row a serves.
func use(a *httpwire.Adapter, mount []string) httpwire.AdapterUse {
	u := httpwire.AdapterUse{Adapter: a, Mount: mount}
	for _, ep := range a.Endpoints {
		if !slices.Contains(mount, ep.Name) {
			u.Skip = append(u.Skip, ep.Name)
		}
	}
	return u
}
