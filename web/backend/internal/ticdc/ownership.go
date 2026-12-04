// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

const ownershipFileName = ".controller.lock"

// dataDirOwnership prevents multiple backend processes from scheduling the
// same persisted tasks. The lock is owned by the open file descriptor, so an
// unclean process exit releases it automatically without deleting the file.
type dataDirOwnership struct {
	file *os.File
	once sync.Once
}

func acquireDataDirOwnership(dir string) (*dataDirOwnership, error) {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	path := filepath.Join(dir, ownershipFileName)
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	if err := lockDataDirFile(file); err != nil {
		owner, _ := os.ReadFile(path)
		_ = file.Close()
		if isDataDirLockConflict(err) {
			ownerPID := strings.TrimSpace(string(owner))
			if ownerPID != "" {
				return nil, fmt.Errorf("TiCDC 数据目录已由后端进程 %s 管理，请停止重复实例或为其配置独立数据目录", ownerPID)
			}
			return nil, errors.New("TiCDC 数据目录已由另一个后端实例管理，请停止重复实例或为其配置独立数据目录")
		}
		return nil, fmt.Errorf("锁定 TiCDC 数据目录失败: %w", err)
	}
	if err := file.Truncate(0); err != nil {
		_ = unlockDataDirFile(file)
		_ = file.Close()
		return nil, err
	}
	if _, err := file.Seek(0, 0); err != nil {
		_ = unlockDataDirFile(file)
		_ = file.Close()
		return nil, err
	}
	if _, err := file.WriteString(strconv.Itoa(os.Getpid()) + "\n"); err != nil {
		_ = unlockDataDirFile(file)
		_ = file.Close()
		return nil, err
	}
	if err := file.Sync(); err != nil {
		_ = unlockDataDirFile(file)
		_ = file.Close()
		return nil, err
	}
	return &dataDirOwnership{file: file}, nil
}

func (o *dataDirOwnership) close() error {
	if o == nil || o.file == nil {
		return nil
	}
	var closeErr error
	o.once.Do(func() {
		unlockErr := unlockDataDirFile(o.file)
		fileErr := o.file.Close()
		if unlockErr != nil {
			closeErr = unlockErr
		} else {
			closeErr = fileErr
		}
	})
	return closeErr
}
