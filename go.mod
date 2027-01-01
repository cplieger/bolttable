module github.com/cplieger/bolttable/v2

go 1.27.5

// A redesign of the update, copy and restore of a store, taken back in v2.0.0-dev.40.
retract [v2.0.0-dev.32, v2.0.0-dev.39]

require (
	github.com/cplieger/go/apptest v1.0.0-dev.33
	github.com/cplieger/go/filesafe v1.3.0-dev.24
	github.com/cplieger/go/health/v2 v2.1.0-dev.27
	github.com/cplieger/go/sealed/v2 v2.0.0-dev.22
	github.com/cplieger/go/slogx v1.2.0-dev.8
	go.etcd.io/bbolt v1.5.1
	golang.org/x/sys v0.51.0
)

require (
	github.com/cplieger/go/core v1.0.0-dev.21 // indirect
	github.com/cplieger/go/masked v1.1.0-dev.5 // indirect
)
