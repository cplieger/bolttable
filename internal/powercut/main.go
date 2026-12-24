//go:build linux

// Command powercut tests what a power cut in the middle of an update or a
// restore leaves of a store. It records every write, sync, link and rename of
// one with strace, builds the folder as it could be on the disk after a cut at
// a random moment, and opens it:
//
//	go run ./internal/powercut -cuts 300
//
// What a file's sync covered is on the disk. Of the writes after it a random
// part is, some torn at a sector. A name is on the disk once its folder was
// synced; of the later ones a random part is, or only the first ones. The store
// must then hold all old or all new records, every older file beside it must be
// whole, and the next start must finish what was begun.
//
// With -without-file-syncs it leaves the syncs of files out, and must find
// broken stores: a test that cannot fail tests nothing.
package main

import (
	"bufio"
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log"
	"log/slog"
	"maps"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/cplieger/bolttable/v2"
)

func main() {
	cuts := flag.Int("cuts", 300, "power cuts to try for the update and for the restore")
	seed := flag.Uint64("seed", uint64(time.Now().UnixNano()), "of the random moments")
	control := flag.Bool("without-file-syncs", false, "leave out the syncs of files; broken stores are then expected")
	run := flag.String("run", "", "used by the program itself: open the store in this folder and end")
	flag.Parse()
	if *run != "" {
		if _, err := open(*run); err != nil {
			log.Fatal(err)
		}
		return
	}
	broken := 0
	for _, kind := range []string{"update", "restore"} {
		n, err := try(kind, *cuts, rand.New(rand.NewPCG(*seed, 1)), *control) //nolint:gosec // G404: not a secret
		if err != nil {
			log.Fatal(kind, ": ", err)
		}
		broken += n
	}
	fmt.Println("seed", *seed)
	if (broken > 0) != *control {
		log.Fatal(broken, " broken stores")
	}
}

type before struct {
	Text string `json:"text"`
}

type after struct {
	Words []string `json:"words"`
}

const rows = 500

// declare is the store of the program's version form.
func declare(form int) (*bolttable.Schema, func(db *bolttable.DB) (string, error), func(tx *bolttable.Tx, id uint64, text string) error) { //nolint:gocritic // unnamedResult: the comment names them
	s := bolttable.Must(bolttable.NewSchema("powercut"))
	ns := bolttable.Must(s.Namespace("rows", bolttable.NamespaceOptions{ID: "powercut"}))
	o := bolttable.TableOptions{ID: "powercut.rows", Form: form}
	if form == 1 {
		t := bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[before](), o))
		return s, func(db *bolttable.DB) (string, error) {
			return digest(db, t, func(v *before) string { return v.Text })
		}, func(tx *bolttable.Tx, id uint64, text string) error { return t.Put(tx, id, &before{text}) }
	}
	t := bolttable.Must(bolttable.DefineTable(ns, "rows", bolttable.Uint64Key{}, bolttable.JSON[after](), o))
	bolttable.Must(bolttable.DefineIndex(t, "word", bolttable.IndexOptions{}, func(_ uint64, v *after) ([]bolttable.Entry, error) {
		return []bolttable.Entry{{Key: []byte(v.Words[0])}}, nil
	}))
	if err := bolttable.DefineStep(t, 1, bolttable.Uint64Key{}, bolttable.JSON[before](), func(id uint64, v *before) (uint64, *after, error) {
		return id, &after{strings.Fields(v.Text)}, nil
	}); err != nil {
		log.Fatal(err)
	}
	return s, func(db *bolttable.DB) (string, error) {
		return digest(db, t, func(v *after) string { return strings.Join(v.Words, " ") })
	}, nil
}

// digest names what a store holds: the number of its records and which text
// they have.
func digest[V any](db *bolttable.DB, t *bolttable.Table[uint64, V], text func(*V) string) (string, error) {
	texts, n := map[string]int{}, 0
	err := db.View(context.Background(), func(r *bolttable.ReadTx) error {
		return t.Scan(r, bolttable.Range{}, func(id uint64, v *V) (bool, error) {
			own, _, _ := strings.Cut(text(v), " of ")
			if want := fmt.Sprintf("row %d", id); own != want {
				return false, fmt.Errorf("record %d says %q", id, own)
			}
			_, which, _ := strings.Cut(text(v), " of ")
			texts[which]++
			n++
			return true, nil
		})
	})
	return fmt.Sprint(n, " ", texts), err
}

var options = bolttable.Options{Name: "powercut", Logger: slog.New(slog.DiscardHandler)}

// open opens the store in dir with the newer program and answers its digest.
func open(dir string) (string, error) {
	s, sum, _ := declare(2)
	db, err := bolttable.Open(context.Background(), filepath.Join(dir, "a.db"), s, options)
	if err != nil {
		return "", err
	}
	d, err := sum(db)
	return d, errors.Join(err, db.Close(context.Background()))
}

// fill makes a store of the older program at path, every record saying which.
func fill(path, which string, then func(db *bolttable.DB) error) error {
	s, _, put := declare(1)
	db, err := bolttable.Open(context.Background(), path, s, options)
	if err != nil {
		return err
	}
	err = db.Update(context.Background(), func(tx *bolttable.Tx) error {
		for id := uint64(1); id <= rows; id++ {
			if fail := put(tx, id, fmt.Sprintf("row %d of %s", id, which)); fail != nil {
				return fail
			}
		}
		return nil
	})
	if err == nil && then != nil {
		err = then(db)
	}
	return errors.Join(err, db.Close(context.Background()))
}

// event is one step of the recording.
type event struct {
	kind string // write, size, sync, name, gone, dir, syncdir
	dir  string // the folder a name is in, or that is synced
	name string
	data []byte
	at   int64
	file int
}

func try(kind string, cuts int, r *rand.Rand, control bool) (broken int, err error) { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	top, err := os.MkdirTemp("", "powercut-")
	if err != nil {
		return 0, err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(top)) }()
	rec := filepath.Join(top, "rec")
	if fail := os.Mkdir(rec, 0o700); fail != nil {
		return 0, fail
	}
	old := "the store"
	var waiting func(db *bolttable.DB) error
	if kind == "restore" {
		cp := filepath.Join(top, "copy.db")
		if fail := fill(filepath.Join(top, "other.db"), "the copy", func(db *bolttable.DB) error { _, fail := db.CopyTo(context.Background(), cp); return fail }); fail != nil {
			return 0, fail
		}
		waiting = func(db *bolttable.DB) error { _, fail := db.PlaceRestore(context.Background(), cp); return fail }
	}
	if fail := fill(filepath.Join(rec, "a.db"), old, waiting); fail != nil {
		return 0, fail
	}
	start, err := snapshot(rec)
	if err != nil {
		return 0, err
	}
	events, err := record(rec, filepath.Join(top, "trace"), start)
	if err != nil {
		return 0, err
	}
	want, err := open(rec)
	if err != nil {
		return 0, err
	}
	if control {
		events = slices.DeleteFunc(events, func(e event) bool { return e.kind == "sync" }) //nolint:goconst // a word of the output
	}
	marks := []int{}
	for i, e := range events {
		if e.kind != "write" && e.kind != "size" { //nolint:goconst // a word of the output
			marks = append(marks, i)
		}
	}
	count := map[string]int{}
	for i := range cuts {
		cut := r.IntN(len(events) + 1)
		if i%3 > 0 { // most around a step whose order matters
			cut = min(len(events), marks[r.IntN(len(marks))]+r.IntN(3))
		}
		dir := filepath.Join(top, "image")
		if err := errors.Join(os.RemoveAll(dir), start.after(events[:cut], r, i%2 == 0).write(dir)); err != nil {
			return 0, err
		}
		found := judge(dir, want, count)
		if found != nil {
			broken++
			fmt.Printf("%s, cut %d of %d: %v\n", kind, cut, len(events), found)
		}
	}
	fmt.Println(kind, "with", len(events), "steps:", count)
	return broken, nil
}

// judge looks at the store in dir as the cut left it, and then starts the
// program on it.
func judge(dir, want string, count map[string]int) error {
	c, err := bolttable.Look(context.Background(), filepath.Join(dir, "a.db"))
	if err != nil {
		return err
	}
	if len(c.Tables) != 1 || c.Tables[0].Records != rows || c.Damaged() > 0 {
		return fmt.Errorf("the store holds %+v", c.Tables)
	}
	count[fmt.Sprintf("form %d", c.Tables[0].Form)]++
	copies, err := bolttable.Copies(filepath.Join(dir, "a.db"))
	if err != nil {
		return err
	}
	for _, old := range copies {
		if c, fail := bolttable.Look(context.Background(), old.Path); fail != nil || c.Damaged() > 0 {
			return fmt.Errorf("the older file: %+v, %w", c.Tables, err)
		}
		count["older file whole"]++
	}
	got, err := open(dir)
	if err == nil && got != want {
		err = fmt.Errorf("the next start leaves %s, want %s", got, want)
	}
	if err == nil {
		count["next start finished"]++
	}
	return err
}

// disk is what a folder holds: files by number, names for them, folders.
type disk struct {
	files map[int][]byte
	names map[string]int
	dirs  map[string]bool
}

func snapshot(root string) (disk, error) {
	d := disk{map[int][]byte{}, map[string]int{}, map[string]bool{".": true}}
	return d, filepath.WalkDir(root, func(path string, e fs.DirEntry, err error) error {
		if err != nil || path == root {
			return err
		}
		name, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		if e.IsDir() {
			d.dirs[name] = true
			return nil
		}
		n := len(d.files)
		d.names[name] = n
		d.files[n], err = os.ReadFile(path) //nolint:gosec // G122: a trial in its own folder
		return err
	})
}

func (d disk) write(root string) error {
	if err := os.Mkdir(root, 0o700); err != nil {
		return err
	}
	for _, dir := range slices.Sorted(maps.Keys(d.dirs)) {
		if err := os.MkdirAll(filepath.Join(root, dir), 0o700); err != nil {
			return err
		}
	}
	made := map[int]string{}
	for _, name := range slices.Sorted(maps.Keys(d.names)) {
		path, n := filepath.Join(root, name), d.names[name]
		if !d.dirs[filepath.Dir(name)] {
			continue // its folder never reached the disk
		}
		var err error
		if first, ok := made[n]; ok {
			err = os.Link(first, path)
		} else {
			err = os.WriteFile(path, d.files[n], 0o600)
			made[n] = path
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// after is d as the disk could hold it when the power goes after events. With
// ordered, names reach the disk in their order.
func (d disk) after(events []event, r *rand.Rand, ordered bool) disk { //nolint:gocognit,gocyclo // one pass whose steps stand in the order they happen
	out := disk{map[int][]byte{}, maps.Clone(d.names), maps.Clone(d.dirs)}
	for n, b := range d.files {
		out.files[n] = slices.Clone(b)
	}
	writes, names := map[int][]event{}, map[string][]event{}
	for _, e := range events {
		switch e.kind {
		case "write", "size":
			writes[e.file] = append(writes[e.file], e)
		case "sync":
			for _, w := range writes[e.file] {
				out.apply(w)
			}
			delete(writes, e.file)
		case "syncdir":
			for _, n := range names[e.dir] {
				out.apply(n)
			}
			delete(names, e.dir)
		default:
			names[e.dir] = append(names[e.dir], e)
		}
	}
	for _, dir := range slices.Sorted(maps.Keys(names)) {
		left := names[dir]
		if ordered {
			left = left[:r.IntN(len(left)+1)]
		}
		for _, e := range left {
			if ordered || r.IntN(2) == 0 {
				out.apply(e)
			}
		}
	}
	for _, n := range slices.Sorted(maps.Keys(writes)) {
		for _, w := range writes[n] {
			if r.IntN(2) == 0 {
				continue
			}
			if w.kind == "write" && r.IntN(8) == 0 {
				w.data = w.data[:r.IntN(len(w.data)/512+1)*512]
			}
			out.apply(w)
		}
	}
	return out
}

func (d disk) apply(e event) { //nolint:gocritic // hugeParam: a copy a call is cheap beside the reading
	switch e.kind {
	case "write":
		b := d.files[e.file]
		if end := e.at + int64(len(e.data)); end > int64(len(b)) {
			b = append(b, make([]byte, end-int64(len(b)))...)
		}
		copy(b[e.at:], e.data)
		d.files[e.file] = b
	case "size":
		b := d.files[e.file]
		if e.at <= int64(len(b)) {
			d.files[e.file] = b[:e.at]
		} else {
			d.files[e.file] = append(b, make([]byte, e.at-int64(len(b)))...)
		}
	case "dir":
		d.dirs[e.name] = true
	case "name": //nolint:goconst // a word of the output
		d.names[e.name] = e.file
	case "gone": //nolint:goconst // a word of the output
		delete(d.names, e.name)
	}
}

// The lines of strace -f -y -xx: every text in hex.
const hexText = `((?:\\x[0-9a-f]{2})*)`

var (
	openCall   = regexp.MustCompile(`^openat\([^<]*<` + hexText + `>, "` + hexText + `", ([A-Z_|]+)`)
	mkdirCall  = regexp.MustCompile(`^mkdirat\([^<]*<` + hexText + `>, "` + hexText + `"`)
	pwriteCall = regexp.MustCompile(`^pwrite64\(\d+<` + hexText + `>, "` + hexText + `", \d+, (\d+)\)`)
	writeCall  = regexp.MustCompile(`^write\(\d+<` + hexText + `>, "` + hexText + `", \d+\)`)
	sizeCall   = regexp.MustCompile(`^ftruncate\(\d+<` + hexText + `>, (\d+)\)`)
	syncCall   = regexp.MustCompile(`^f(?:data)?sync\(\d+<` + hexText + `>\)`)
	twoCall    = regexp.MustCompile(`^(linkat|renameat2?)\([^<]*<` + hexText + `>, "` + hexText + `", [^<]*<` + hexText + `>, "` + hexText + `"`)
	unlinkCall = regexp.MustCompile(`^unlinkat\([^<]*<` + hexText + `>, "` + hexText + `"`)
	resumed    = regexp.MustCompile(`^<\.{3} \w+ resumed>`)
)

func text(h string) string {
	b, err := hex.DecodeString(strings.ReplaceAll(h, `\x`, ""))
	if err != nil {
		log.Fatal(err)
	}
	return string(b)
}

// record runs the program on the store in dir under strace and answers its
// steps on what is in dir.
func record(dir, trace string, d disk) ([]event, error) {
	self, err := os.Executable()
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(context.Background(), "strace", "-f", "-y", "-xx", "-s", "100000000", "-o", trace,
		"-e", "trace=openat,mkdirat,pwrite64,write,ftruncate,fsync,fdatasync,linkat,renameat,renameat2,unlinkat", self, "-run", dir)
	if out, fail := cmd.CombinedOutput(); fail != nil {
		return nil, fmt.Errorf("strace: %w: %s", err, out)
	}
	f, err := os.Open(trace)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	t := tracer{root: dir, names: maps.Clone(d.names), dirs: maps.Clone(d.dirs), next: len(d.files), at: map[int]int64{}}
	half := map[string]string{} // a call another thread's line interrupts
	lines := bufio.NewScanner(f)
	lines.Buffer(nil, 1<<28)
	for lines.Scan() {
		pid, line, _ := strings.Cut(lines.Text(), " ")
		line = strings.TrimLeft(line, " ")
		if begun, ok := strings.CutSuffix(line, "<unfinished ...>"); ok {
			half[pid] = strings.TrimRight(begun, " ")
			continue
		}
		if m := resumed.FindString(line); m != "" {
			line = half[pid] + line[len(m):]
		}
		if !strings.Contains(line, ") = -1 ") {
			t.line(line)
		}
	}
	return t.events, lines.Err()
}

// tracer follows the names while it reads the recording.
type tracer struct {
	root   string
	names  map[string]int
	dirs   map[string]bool
	at     map[int]int64 // where the next plain write of a file goes
	events []event
	next   int
}

// name is the path below the root, "" for one outside.
func (t *tracer) name(path string) string {
	name, err := filepath.Rel(t.root, path)
	if err != nil || strings.HasPrefix(name, "..") {
		return ""
	}
	return name
}

func (t *tracer) in(dir, name string) string { return t.name(filepath.Join(text(dir), text(name))) }

func (t *tracer) add(e event) { t.events = append(t.events, e) } //nolint:gocritic // hugeParam: a copy a call is cheap beside the reading

func (t *tracer) line(l string) { //nolint:gocognit // one pass whose steps stand in the order they happen
	if m := openCall.FindStringSubmatch(l); m != nil {
		name := t.in(m[1], m[2])
		if _, there := t.names[name]; name != "" && !there && strings.Contains(m[3], "O_CREAT") {
			t.names[name] = t.next
			t.add(event{kind: "name", dir: filepath.Dir(name), name: name, file: t.next})
			t.next++
		}
		return
	}
	if m := mkdirCall.FindStringSubmatch(l); m != nil {
		if name := t.in(m[1], m[2]); name != "" {
			t.dirs[name] = true
			t.add(event{kind: "dir", dir: filepath.Dir(name), name: name})
		}
		return
	}
	if m := twoCall.FindStringSubmatch(l); m != nil {
		from, to := t.in(m[2], m[3]), t.in(m[4], m[5])
		if n, ok := t.names[from]; ok && to != "" {
			t.names[to] = n
			t.add(event{kind: "name", dir: filepath.Dir(to), name: to, file: n})
			if m[1] != "linkat" {
				delete(t.names, from)
				t.add(event{kind: "gone", dir: filepath.Dir(from), name: from})
			}
		}
		return
	}
	if m := unlinkCall.FindStringSubmatch(l); m != nil {
		name := t.in(m[1], m[2])
		if _, ok := t.names[name]; ok {
			delete(t.names, name)
			t.add(event{kind: "gone", dir: filepath.Dir(name), name: name})
		}
		return
	}
	t.content(l)
}

func (t *tracer) content(l string) {
	number := func(s string) int64 { n, _ := strconv.ParseInt(s, 10, 64); return n }
	if m := cmp.Or(first(pwriteCall, l), first(writeCall, l), first(sizeCall, l), first(syncCall, l)); m != nil {
		path := t.name(text(m.all[1]))
		n, ok := t.names[path]
		switch {
		case m.call == syncCall && t.dirs[path]:
			t.add(event{kind: "syncdir", dir: path})
		case !ok: // a file without a name, or one outside
		case m.call == syncCall:
			t.add(event{kind: "sync", file: n})
		case m.call == sizeCall:
			t.add(event{kind: "size", file: n, at: number(m.all[2])})
		case m.call == pwriteCall:
			t.add(event{kind: "write", file: n, data: []byte(text(m.all[2])), at: number(m.all[3])})
		default:
			b := []byte(text(m.all[2]))
			t.add(event{kind: "write", file: n, data: b, at: t.at[n]})
			t.at[n] += int64(len(b))
		}
	}
}

type match struct {
	call *regexp.Regexp
	all  []string
}

func first(call *regexp.Regexp, l string) *match {
	if m := call.FindStringSubmatch(l); m != nil {
		return &match{call, m}
	}
	return nil
}
