package boltwire

import "github.com/cplieger/go/httpwire"

// Adapter answers the core's bundle, built fresh on each call: Owner and
// CodeSpecs, with no rows. An app lists it once in each table that serves a
// row listing Owner, so the core's codes are in that table's catalog.
func Adapter() *httpwire.Adapter {
	return &httpwire.Adapter{
		Name:   "boltwire",
		Specs:  CodeSpecs(),
		Owners: []*httpwire.Owner{Owner()},
	}
}
