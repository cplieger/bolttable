# Migrating

This page lists each change to `/v2`'s API or file format that asks an app to change, newest first: what changed, then what to edit. To see what changed between the tag you build on and a newer one, run `git diff <old-tag>..<new-tag> -- docs/migrating.md`.

## Files of an earlier layout are refused

This build writes layout 3. An open of a file written by `v2.0.0-dev.1` or `v2.0.0-dev.2`, which hold layout 2, answers `ErrFormat`. Reseed the store: remove the data file with the app stopped, and let `Create` build a new one.

## `FileError.Path` is a method

`FileError` has no `Path` field. Call `Path()`, which answers the refused file relative to the data file's directory, such as `x.db.lock` or `.x.db.bolttable/work`. It is empty for the data file and its directory, which the caller named. Join it to the directory you opened the store in if you need the full name.

A failed prune of a copy is now a `*FileError` whose check is `FilePrivateDir`, with `Path()` naming the copy.

## Errors hold no absolute path

Errors about files beside a store, and errors of a failed commit, close, copy or space reading, no longer hold an `*fs.PathError`, `*os.LinkError` or `*os.SyscallError`. They keep the errno alone. Code that read the path through `errors.As` with one of those types reads `FileError.Path()` instead. `errors.Is` with `fs.ErrNotExist`, `fs.ErrPermission` or a `syscall.Errno` still matches.

A failure to grow the data file carries the engine's text with the file's name cut out, and no errno.

## `SpaceError.Dir` is removed

`SpaceError` names `Op`, `Need` and `Free` only. Its text never includes `Err`.

## `PanicError.Stack` is removed

Read `PanicError.Trace`: one `function file:line` line per frame, with no argument values and no frame of package `runtime`. Its first line is the function that panicked.
