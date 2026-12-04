// Copyright 2026 TenSafe, Inc.

package service

import (
	"dbnginx-web/backend/internal/model"
	"errors"
)

var (
	ErrLicenseExpired       = errors.New("授权已到期，请导入有效授权文件后继续操作")
	ErrLicenseInvalid       = errors.New("授权文件无效或验签失败")
	ErrLicenseQuotaExceeded = errors.New("同步链路授权额度不足，请升级授权或删除不再使用的任务")
	ErrLicenseKeyMissing    = errors.New("系统尚未配置授权验签公钥，请联系交付人员")
)

// LicensePolicy is installed by the commercial entrypoint. The community
// build uses the same store and admission code without installing a policy.
type LicensePolicy interface {
	Status(pipelines int) model.LicenseStatus
	Check(pipelines int) error
	CheckValidity() error
	Import(content []byte) (model.LicenseStatus, error)
}
