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

// threadView is what a catch-up answers for a changed thread: its messages,
// read in the catch-up's transaction.
type threadView struct {
	Thread   string `json:"thread"`
	Messages int    `json:"messages"`
}

// threadAnswer answers a thread root from its messages, keyed
// "<thread>/<message>"; a thread with none left is removed.
func threadAnswer(tx *bolttable.ReadTx, thread []byte) (threadView, bool, error) {
	v := threadView{Thread: string(thread)}
	err := messages.Scan(tx, bolttable.Range{Prefix: append(bytes.Clone(thread), '/')}, func([]byte, *message) (bool, error) {
		v.Messages++
		return true, nil
	})
	return v, v.Messages > 0, err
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
	// message, answering its synthetic thread subject as a row.
	store = changefeed.Source{Name: "store", Schema: schema, Kinds: []changefeed.Kind{
		changefeed.Rows("messages", messages,
			func(k []byte) string { return string(k) },
			func(_ *bolttable.ReadTx, _ []byte, m *message) (messageView, error) { return messageView(*m), nil }),
		changefeed.Signal("budgets", budgets),
		changefeed.Roots("threads", []byte("thread:"),
			func(k []byte) string { return string(k) }, threadAnswer),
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
	// answer is what a catch-up of the threads kind reads for thread t1.
	answer := func() {
		err := live.View(ctx, func(tx *bolttable.ReadTx) error {
			v, found, err := threadAnswer(tx, []byte("t1"))
			fmt.Printf("thread %s: %d messages, found %t\n", v.Thread, v.Messages, found)
			return err
		})
		if err != nil {
			log.Fatal(err)
		}
	}
	err = live.Update(ctx, func(tx *bolttable.Tx) error {
		return messages.Put(tx, []byte("t1/m1"), &message{Text: "hello"})
	})
	if err != nil {
		log.Fatal(err)
	}
	answer()
	err = live.Update(ctx, func(tx *bolttable.Tx) error {
		_, err := messages.Delete(tx, []byte("t1/m1"))
		return err
	})
	if err != nil {
		log.Fatal(err)
	}
	answer()
	// Output:
	// revision 1: message t1/m1, thread:t1
	// thread t1: 1 messages, found true
	// revision 2: message t1/m1, thread:t1
	// thread t1: 0 messages, found false
}
