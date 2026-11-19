package changefeed_test

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/cplieger/bolttable"
	"github.com/cplieger/bolttable/changefeed"
)

type message struct {
	Text string `json:"text"`
}

// messageView is what a catch-up answers for a changed message.
type messageView struct {
	Text string `json:"text"`
}

var (
	schema   = bolttable.NewSchema("store")
	chat     = bolttable.Must(schema.Namespace("chat"))
	messages = bolttable.Must(bolttable.Define(chat, 0x01, "messages",
		bolttable.BytesKey{}, bolttable.JSON[message](1), bolttable.TableOptions{}))
	budgets = bolttable.Must(bolttable.Define(chat, 0x02, "budgets",
		bolttable.BytesKey{}, bolttable.JSON[int](1), bolttable.TableOptions{}))

	// store is the product store's source: messages answer their rows,
	// budgets only name themselves, and threads is the parent kind of a
	// message, claiming its synthetic thread subject.
	store = changefeed.Source{Name: "store", Schema: schema, Kinds: []changefeed.Kind{
		changefeed.Rows("messages", messages,
			func(k []byte) string { return string(k) },
			func(_ []byte, m *message) messageView { return messageView(*m) }),
		changefeed.Signal("budgets", budgets),
		changefeed.Signal("threads").WithSynthetic([]byte("thread:")),
	}}
)

// threadOf names the thread of a message, read from its key
// "<thread>/<message>", so a deleted message still names its thread.
func threadOf(_ *bolttable.Tx, s bolttable.Subject) ([]bolttable.Subject, error) {
	if s[0] != messages.Prefix() {
		return nil, nil
	}
	k, err := messages.Key(s)
	if err != nil {
		return nil, err
	}
	thread, _, _ := bytes.Cut(k, []byte("/"))
	return []bolttable.Subject{bolttable.Synthetic(append([]byte("thread:"), thread...))}, nil
}

func ExampleWithParents() {
	dir, err := os.MkdirTemp("", "changefeed-example")
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = os.RemoveAll(dir) }()
	live, err := bolttable.NewLive(filepath.Join(dir, "store.bolt"), store.Schema, bolttable.Options{
		Retention:    1000,
		BeforeCommit: changefeed.WithParents(threadOf),
		OnCommit: func(c bolttable.Change) {
			var names []string
			for _, s := range c.Subjects {
				if s[0] == bolttable.SyntheticPrefix {
					names = append(names, string(s[1:]))
				} else {
					k, _ := messages.Key(s)
					names = append(names, "message "+string(k))
				}
			}
			fmt.Printf("revision %d: %s\n", c.Rev, strings.Join(names, ", "))
		},
	})
	if err != nil {
		log.Fatal(err)
	}
	defer func() { _ = live.Close() }()
	if err := live.Open(); err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()
	err = live.Update(ctx, func(tx *bolttable.Tx) error {
		return messages.Put(tx, []byte("t1/m1"), &message{Text: "hello"})
	})
	if err != nil {
		log.Fatal(err)
	}
	err = live.Update(ctx, func(tx *bolttable.Tx) error {
		_, err := messages.Delete(tx, []byte("t1/m1"))
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	// Output:
	// revision 1: message t1/m1, thread:t1
	// revision 2: message t1/m1, thread:t1
}
