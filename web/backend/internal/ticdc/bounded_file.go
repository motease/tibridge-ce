// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
)

func readSmallFile(path string, limit int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("%s 超过 %d 字节", filepath.Base(path), limit)
	}
	return data, nil
}
