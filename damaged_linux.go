package bolttable

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"unicode/utf8"
)

// damagedRecord is one line of the file an open with Options.DropDamaged
// keeps the damaged records in. Key and Value are the stored bytes in base64,
// Value without its checksum; Text is Value as text where it is one.
//
//nolint:govet // fieldalignment: the fields stand in the order they are read in
type damagedRecord struct {
	Table string `json:"table"`
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
	Text  string `json:"text,omitempty"`
}

// damagedFile takes the damaged records an update leaves out. It exists in
// work/ from the first one on.
type damagedFile struct {
	f     *os.File
	enc   *json.Encoder
	name  string
	count int
}

// drop writes the damaged record of table at key to the damaged file.
func (op *opening) drop(table string, key, value []byte) error {
	d := &op.damaged
	if d.f == nil {
		d.name = freshWorkName("damaged")
		f, err := op.priv.work.OpenFile(d.name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return fileError(filePrivateDir, op.priv.work.path(d.name), err)
		}
		d.f, d.enc = f, json.NewEncoder(f)
	}
	d.count++
	r := damagedRecord{Table: table, Key: key, Value: value[min(recordSum, len(value)):]}
	if utf8.Valid(r.Value) {
		r.Text = string(r.Value)
	}
	return d.enc.Encode(r)
}

// keepDamaged makes the damaged file durable under copies/, where nothing
// removes it, and answers its path; "" when no record was dropped.
func (op *opening) keepDamaged() (string, error) {
	d := &op.damaged
	if d.f == nil {
		return "", nil
	}
	err := d.f.Sync()
	if cerr := d.f.Close(); err == nil {
		err = cerr
	}
	d.f = nil
	if err != nil {
		return "", fileError(filePrivateDir, op.priv.work.path(d.name), err)
	}
	private, kept := privateDirName(op.base), d.name+".jsonl"
	from := filepath.Join(private, workDir, d.name)
	if err := linkNew(dataDir(op.lock.anchor), from, filepath.Join(private, copiesDir, kept), op.priv.copies); err != nil {
		return "", err
	}
	return joinRoot(op.priv.copies.Root, kept), op.priv.work.Remove(d.name)
}

// discardDamaged ends an attempt's damaged file.
func (op *opening) discardDamaged() {
	if op.damaged.f != nil {
		_ = op.damaged.f.Close()
		_ = op.priv.work.Remove(op.damaged.name)
	}
	op.damaged = damagedFile{}
}

// plural is n with noun, an s added for more than one.
func plural(n int, noun string) string {
	if n == 1 {
		return "1 " + noun
	}
	return strconv.Itoa(n) + " " + noun + "s"
}
