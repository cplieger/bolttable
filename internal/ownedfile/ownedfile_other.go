//go:build !linux

package ownedfile

import (
	"errors"
	"os"
)

func openOwned(*os.Root, string, int) (*os.File, error) { return nil, errors.ErrUnsupported }

func openInput(string) (*os.File, error) { return nil, errors.ErrUnsupported }
