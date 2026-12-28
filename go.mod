module github.com/cplieger/bolttable/v2

go 1.27.5

// A redesign of the update, copy and restore of a store, taken back in v2.0.0-dev.40.
retract [v2.0.0-dev.32, v2.0.0-dev.39]

require (
	github.com/cplieger/go/apptest v1.0.0-dev.22
	github.com/cplieger/go/filesafe v1.3.0-dev.18
	github.com/cplieger/go/health/v2 v2.1.0-dev.15
	github.com/cplieger/go/sealed/v2 v2.0.0-dev.16
	github.com/cplieger/go/slogx v1.2.0-dev.6
	go.etcd.io/bbolt v1.5.1
	golang.org/x/sys v0.51.0
)

require github.com/cplieger/go/masked v1.1.0-dev.3 // indirect
