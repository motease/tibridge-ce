// Copyright 2026 TenSafe, Inc.

package main

import (
	"context"
	"fmt"
	"os"

	"dbnginx-web/backend/internal/ticdc"
)

func main() {
	if len(os.Args) != 5 {
		fmt.Fprintln(os.Stderr, "usage: check-mysql-row DATA_DIR/engine TASK_ID CDC_BINARY POLICY_JSON")
		os.Exit(2)
	}
	policy, err := os.ReadFile(os.Args[4])
	if err == nil {
		var detail string
		detail, err = ticdc.CheckMySQLRowPolicy(context.Background(), os.Args[1], os.Args[2], os.Args[3], policy)
		if err == nil {
			fmt.Println(detail + "，目标配置检查通过")
			return
		}
	}
	fmt.Fprintln(os.Stderr, err)
	os.Exit(1)
}
