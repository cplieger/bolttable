package changefeed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"unicode/utf8"

	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
)

// The feed's own event names; an app event takes neither.
const (
	eventChanged   = "changed"
	eventListening = "listening"
)

// The codes a stream request is refused with before it starts.
const (
	codeInternal    = "internal_error"
	codeMaintenance = "maintenance"
)

// largestIDLine is sse's "id: <epoch>:<offset>\n" at a 16-byte hub epoch
// and the 16 digits of sse.MaxOffset, the longest id a hub writes.
const largestIDLine = len("id: ") + 16 + 1 + 16 + 1

// hubState is what quiesce and Shutdown hold over every view's hub.
type hubState struct {
	mu      sync.Mutex
	holders int  // quiesce calls not yet resumed
	shut    bool // Shutdown ran
}

func (f *Feed) newHub() (*sse.Hub, error) {
	opts := append([]sse.Option{sse.WithLogger(f.logger)}, f.hubOptions...)
	return sse.New(opts...)
}

// heldNames is the kinds of s in held, in name order.
func (s *source) heldNames(held uint64) []string {
	var names []string
	for _, i := range s.sorted {
		if held&(1<<(s.first+i)) != 0 {
			names = append(names, s.names[i])
		}
	}
	return names
}

// publishChanged publishes the changed frame of the view's newest revision
// of s, naming the kinds in held; v.mu is held, so the view's frames leave
// in the order its revisions move.
func (v *view) publishChanged(f *Feed, s *source, vs *viewSource, held uint64) {
	data, err := feedwire.EncodeChanged(feedwire.Changed{Source: s.spec.Name, Epoch: vs.epoch, Rev: vs.rev, Kinds: s.heldNames(held)})
	if err == nil {
		_, err = v.hub.Publish(sse.Event{Name: eventChanged, Data: data})
	}
	if err != nil {
		f.logger.Error("changefeed: changed frame not published", "source", s.spec.Name, "view", v.index, "rev", vs.rev, "err", err)
	}
}

// Publish writes the app event name on the hub of every view whose readers
// may hear it. An undeclared name, data that is not UTF-8 (wrapping
// sse.ErrInvalidUTF8) and data whose frame could pass sse.MaxFrameBytes on
// some hub (wrapping sse.ErrFrameTooLarge) are refused before any hub
// publishes it. Publish never blocks; while the feed is quiesced or after
// Shutdown the frame is dropped.
func (f *Feed) Publish(name string, data []byte) error {
	views, ok := f.audience[name]
	switch {
	case !ok:
		return fmt.Errorf("changefeed: Publish of app event %q, which is not declared", name)
	case !utf8.Valid(data):
		return fmt.Errorf("changefeed: app event %q: %w", name, sse.ErrInvalidUTF8)
	}
	if size := largestFrame(name, data); size > sse.MaxFrameBytes {
		return fmt.Errorf("changefeed: app event %q: %w: %d bytes at the longest id, cap %d", name, sse.ErrFrameTooLarge, size, sse.MaxFrameBytes)
	}
	data = bytes.Clone(data)
	var errs []error
	for _, i := range views {
		v := f.views[i]
		v.mu.Lock()
		_, err := v.hub.Publish(sse.Event{Name: name, Data: data})
		v.mu.Unlock()
		if err != nil {
			errs = append(errs, fmt.Errorf("changefeed: app event %q on view %d: %w", name, i, err))
		}
	}
	return errors.Join(errs...)
}

// largestFrame is the size of the frame sse writes for an event at the
// longest id line: the id, event and data lines, data split on CRLF, CR and
// LF, and the closing blank line (sse/frame.go, frameSize).
func largestFrame(name string, data []byte) int {
	cr, lf := bytes.Count(data, []byte{'\r'}), bytes.Count(data, []byte{'\n'})
	lines := 1 + cr + lf - bytes.Count(data, []byte("\r\n"))
	return largestIDLine + len("event: ") + len(name) + 1 + lines*len("data: \n") + len(data) - cr - lf + 1
}

// Stream answers each request with its view's hub, every event in scope, so
// a stream's ids, hello and replay count only its view's frames. Each
// connection's first frame after the hello and any replay is the view's
// listening frame, with no id, its wire member the response's Wire-Version
// as set before Stream runs (none when it is unset). A request no view
// holds, or whose Wire-Version a listening frame cannot carry, answers
// internal_error, logged at ERROR, and a quiesced feed answers maintenance,
// each before the stream starts.
func (f *Feed) Stream() http.Handler {
	return http.HandlerFunc(f.serveStream)
}

func (f *Feed) serveStream(w http.ResponseWriter, r *http.Request) {
	i, err := f.viewOf(r)
	if err == nil && (i < 0 || i >= len(f.views)) {
		err = fmt.Errorf("view %d of %d", i, len(f.views))
	}
	if err != nil {
		f.logger.Error("changefeed: stream request held by no view", "err", err)
		f.refuse(w, r, codeInternal)
		return
	}
	wire := w.Header().Get(headerWireVersion)
	if err := checkWire(wire); err != nil {
		f.logger.Error("changefeed: stream response's Wire-Version is not one a listening frame carries", "wire", wire, "err", err)
		f.refuse(w, r, codeInternal)
		return
	}
	f.hubs.mu.Lock()
	quiet, hub := f.hubs.holders > 0, f.views[i].hub
	f.hubs.mu.Unlock()
	if quiet {
		f.refuse(w, r, codeMaintenance)
		return
	}
	hub.Serve(w, r, sse.WithScope(sse.All()), sse.WithOnConnect(f.onConnect(f.views[i], wire)))
}

// Shutdown stops committing Signal flags and shuts every view's hub, so each
// open stream receives sse:reset with reason shutdown and a later Stream
// answers sse_unavailable. It waits for the signal goroutine and every
// stream to return until ctx ends, answering ctx's error then. A pending
// flag is not committed. A second Shutdown waits as the first.
func (f *Feed) Shutdown(ctx context.Context) error {
	f.hubs.mu.Lock()
	f.hubs.shut = true
	hubs := f.currentHubs()
	f.hubs.mu.Unlock()
	signals := f.stopSignals()
	err := shutHubs(ctx, hubs)
	if signals != nil && err == nil {
		select {
		case <-signals:
		case <-ctx.Done():
			err = ctx.Err()
		}
	}
	return err
}

// quiesce shuts every view's hub, so each open stream receives sse:reset
// with reason shutdown, and Stream answers maintenance until every quiesce
// is resumed; the last resume builds each hub anew, with a new hub epoch,
// unless Shutdown ran. It returns ctx's error, holding nothing, when ctx
// ends before every stream has returned. resume is idempotent.
func (f *Feed) quiesce(ctx context.Context) (resume func(), err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.hubs.mu.Lock()
	f.hubs.holders++
	hubs := f.currentHubs()
	f.hubs.mu.Unlock()
	resume = sync.OnceFunc(f.release)
	if err := shutHubs(ctx, hubs); err != nil {
		resume()
		return nil, err
	}
	return resume, nil
}

// release ends one quiesce; the last one builds every view's hub anew.
func (f *Feed) release() {
	f.hubs.mu.Lock()
	defer f.hubs.mu.Unlock()
	f.hubs.holders--
	if f.hubs.holders > 0 || f.hubs.shut {
		return
	}
	for _, v := range f.views {
		h, err := f.newHub()
		if err != nil {
			f.logger.Error("changefeed: hub not rebuilt after maintenance; its streams answer sse_unavailable", "view", v.index, "err", err)
			continue
		}
		v.mu.Lock()
		v.hub = h
		v.mu.Unlock()
	}
}

// currentHubs is every view's hub; f.hubs.mu is held.
func (f *Feed) currentHubs() []*sse.Hub {
	hubs := make([]*sse.Hub, len(f.views))
	for i, v := range f.views {
		hubs[i] = v.hub
	}
	return hubs
}

// shutHubs shuts every hub at once and waits for their streams to return
// until ctx ends, answering ctx's error then.
func shutHubs(ctx context.Context, hubs []*sse.Hub) error {
	errs := make([]error, len(hubs))
	var wg sync.WaitGroup
	for i, h := range hubs {
		wg.Go(func() { errs[i] = h.Shutdown(ctx) })
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}
