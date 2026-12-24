// Package bolttable keeps an app's data in one bbolt file as typed tables.
//
// A program declares its tables, their indexes, counters and what is deleted
// with what, and opens the file. Every write keeps all of it in step, in one
// save. When a later version of the program declares something else, Open
// brings the file along: it writes a second one, checks it and puts it in the
// first one's place, which stays as a copy.
//
// Start with NewSchema, Schema.Namespace, DefineTable and Open; DB.View reads
// and DB.Update writes. Package settings keeps settings in the same file,
// package copies makes dated copies of it.
package bolttable
