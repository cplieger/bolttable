package sealedfree

import (
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"syscall"
	"testing"

	"github.com/cplieger/go/sealed/v2"
)

func TestFreeKeepsSealedSentinels(t *testing.T) {
	const key = "/srv/s3cr3t-tenant/key"
	err := fmt.Errorf("sealed: open %s: %w", key, errors.Join(sealed.ErrUnsafeKeyFile, &fs.PathError{Op: "stat", Path: key, Err: syscall.EACCES}))
	got := Free(err)
	if !errors.Is(got, sealed.ErrUnsafeKeyFile) || !errors.Is(got, syscall.EACCES) {
		t.Errorf("Free = %v, want sealed's sentinel and the errno", got)
	}
	if pe := (*fs.PathError)(nil); errors.As(got, &pe) {
		t.Errorf("Free = %v, which reaches the *fs.PathError", got)
	}
	if s := fmt.Sprintf("%v %+v %#v", got, got, got); strings.Contains(s, "s3cr3t-tenant") {
		t.Errorf("Free renders %q", s)
	}
}

func TestFreeKeepsEverySealedSentinel(t *testing.T) {
	for _, s := range sentinels {
		if got := Free(fmt.Errorf("open /srv/s3cr3t-tenant/key: %w", s)); !errors.Is(got, s) {
			t.Errorf("Free(%v) = %v, which does not match it", s, got)
		}
	}
}
