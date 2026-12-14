//go:build !linux

package main

// fileMetaExtents reads extents through Linux's FIEMAP alone.
func fileMetaExtents(string) ([]string, error) { return nil, errNoFiemap }
