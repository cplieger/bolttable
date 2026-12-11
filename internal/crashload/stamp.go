package main

import "time"

func init() { register("stamp", runStamps, checkFunc(checkStamp)) }

// stampOps is the stamp phase's operation count.
const stampOps = 30

func runStamps(*workload) error { return nil }

func checkStamp(image) error { return nil }

func storedStampHead(string) (time.Time, bool, error) { return time.Time{}, false, nil }
