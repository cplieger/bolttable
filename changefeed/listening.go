package changefeed

import (
	"fmt"

	"github.com/cplieger/go/sse/v2"
	"github.com/cplieger/go/sse/v2/feedwire"
)

// headerWireVersion is the stream response's header the connection's
// listening frame copies as its wire member.
const headerWireVersion = "Wire-Version"

// checkWire refuses a Wire-Version feedwire cannot write as a listening
// frame's wire member; "" writes none.
func checkWire(wire string) error {
	_, err := feedwire.EncodeListening(feedwire.Listening{Wire: wire})
	return err
}

// onConnect is the stream hook of view v: it writes the view's listening
// frame, its wire member wire. The copy is taken under v.mu and written
// after releasing it, so a slow client stalls only its own connection; a
// commit the copy misses publishes after the connection joined the hub and
// reaches it as a frame.
func (f *Feed) onConnect(v *view, wire string) func(*sse.Writer, sse.Hello) error {
	return func(w *sse.Writer, _ sse.Hello) error {
		data, err := feedwire.EncodeListening(feedwire.Listening{Wire: wire, Sources: v.listening(f)})
		if err != nil {
			return fmt.Errorf("changefeed: view %d listening frame: %w", v.index, err)
		}
		return w.Event(eventListening, data)
	}
}

// listening copies, under v.mu, the epoch and floors of every started
// source the view holds a kind of, in the feed's source order.
func (v *view) listening(f *Feed) []feedwire.ListeningSource {
	v.mu.Lock()
	defer v.mu.Unlock()
	var sources []feedwire.ListeningSource
	for i, vs := range v.at {
		if vs != nil && vs.epoch != "" {
			sources = append(sources, listeningOf(f.sources[i], vs))
		}
	}
	return sources
}

// listeningOf is source s in a listening frame: its epoch and each kind's
// floor, a kind at floor 0 omitted.
func listeningOf(s *source, vs *viewSource) feedwire.ListeningSource {
	floors := map[string]uint64{}
	for i, floor := range vs.floors {
		if floor > 0 {
			floors[s.names[i]] = floor
		}
	}
	return feedwire.ListeningSource{Source: s.spec.Name, Epoch: vs.epoch, Floors: floors}
}

// publishListening publishes the listening frame of source s's new epoch,
// with an id so a resume replays it; v.mu is held, so it leaves before any
// frame of the epoch.
func (v *view) publishListening(f *Feed, s *source, vs *viewSource) {
	data, err := feedwire.EncodeListening(feedwire.Listening{Sources: []feedwire.ListeningSource{listeningOf(s, vs)}})
	if err == nil {
		_, err = v.hub.Publish(sse.Event{Name: eventListening, Data: data})
	}
	if err != nil {
		f.logger.Error("changefeed: listening frame not published", "source", s.spec.Name, "view", v.index, "err", err)
	}
}
