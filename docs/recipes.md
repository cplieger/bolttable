# Recipes

The pieces below use this table:

```go
type Order struct {
	Customer uint64    `json:"customer"`
	At       time.Time `json:"at"`
	Text     string    `json:"text"`
}

orders := bolttable.Must(bolttable.DefineTable(kept, "orders", bolttable.Uint64Key{}, bolttable.JSON[Order](),
	bolttable.TableOptions{ID: "shop.orders"}))
```

## A list by date, the newest first, page by page

Package `ordkey` writes several parts into one key so that they sort as you would sort them:

```go
newest := bolttable.Must(bolttable.DefineIndex(orders, "newest", bolttable.IndexOptions{},
	func(id uint64, o *Order) ([]bolttable.Entry, error) {
		key := ordkey.AppendUint64(nil, o.Customer) // one customer's orders lie together
		key = ordkey.AppendTimeDesc(key, o.At)
		return []bolttable.Entry{{Key: ordkey.AppendUint64(key, id)}}, nil // the id makes each key its own
	}))

// page answers up to n orders of a customer after the position after, nil
// for the first page, and the position for the next call.
func page(r *bolttable.ReadTx, customer uint64, after []byte, n int) (list []Order, last []byte, err error) {
	rg := bolttable.Range{Prefix: ordkey.AppendUint64(nil, customer)}
	if after != nil {
		rg.From = append(slices.Clone(after), 0)
	}
	err = newest.Scan(r, rg, func(h bolttable.IndexHit[uint64]) (bool, error) {
		o, found, err := newest.Row(r, h)
		if err != nil || !found {
			return err == nil, err
		}
		list, last = append(list, o), h.IndexKey
		return len(list) < n, nil
	})
	return list, last, err
}
```

## Records that end by themselves

```go
err := bolttable.DefineEnd(sessions, bolttable.EndOptions[string, Session]{
	At: func(_ string, s *Session) time.Time { return s.Until },
})
```

From that moment on no read answers the record. The library removes it a little later.

## Something many people do at once

`DB.Batch` instead of `DB.Update`, with the same function. Calls that come within ten milliseconds share one save. The function may run twice, so it changes nothing but its transaction.

## Tell the open pages of a change

```go
opts.OnCommit = func(_ context.Context, changes []bolttable.Change) {
	for _, c := range changes {
		if id, err := orders.ParseKey(c.Key); c.Table == orders.ID() && err == nil {
			hub.Changed("order", id)
		}
	}
}
```

## A program for the command line

`Open`, do the work, `Close`. When two of them may run at the same time, let the second wait:

```go
bolttable.Options{Name: "shop", LockWait: 5 * time.Second}
```

While a server has the store open, no other program can read it. Ask the server, or read a copy with `bolttable.Restore` into a file of your own.

## Tests

```go
func TestOrder(t *testing.T) {
	st := bolttabletest.NewStore(t, schema, bolttable.Options{Name: "shop"})
	// st.DB is an open store in a temporary folder, closed when the test ends
}
```

`Restart` closes and opens it again, `Crash` ends it like a kill, and `WithFaults` makes a save fail.
