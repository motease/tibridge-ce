// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"time"
)

type MSSQLCaptureJob struct {
	SourceAddress   string              `json:"source_address"`
	SourceDatabase  string              `json:"source_database"`
	PollingInterval int                 `json:"polling_interval_seconds"`
	Continuous      bool                `json:"continuous"`
	Running         bool                `json:"running"`
	ManagedTasks    []map[string]string `json:"managed_tasks"`
	CollectedAt     string              `json:"collected_at"`
	jobID           string
}

type MSSQLCaptureJobConfig struct {
	PollingInterval         int  `json:"polling_interval_seconds"`
	ExpectedPollingInterval int  `json:"expected_polling_interval_seconds"`
	ConfirmSharedSource     bool `json:"confirm_shared_source"`
}

func (config MSSQLCaptureJobConfig) validate() error {
	if config.PollingInterval < 1 || config.PollingInterval > 86400 {
		return errors.New("源库 CDC 捕获作业轮询间隔必须为 1–86400 秒的整数")
	}
	if !config.ConfirmSharedSource {
		return errors.New("请确认此设置影响同一源库的全部 CDC 读者，并重启捕获作业")
	}
	return nil
}

func (c *Controller) mssqlCaptureJobDB(ctx context.Context, id string) (*sql.DB, Task, error) {
	task, ok := c.store.get(id)
	if !ok {
		return nil, Task{}, os.ErrNotExist
	}
	if task.Engine != "mssql" {
		return nil, Task{}, errors.New("仅 SQL Server 任务支持源库 CDC 捕获作业配置")
	}
	secret, err := os.ReadFile(c.store.path(id, "source.pwd"))
	if err != nil {
		return nil, Task{}, err
	}
	source := task.Source
	source.Password = string(secret)
	db, err := openDB(ctx, "mssql", source)
	if err != nil {
		return nil, Task{}, redactDBError(err, source.Password)
	}
	task.Source = source
	return db, task, nil
}

func readMSSQLCaptureJob(ctx context.Context, db *sql.DB) (MSSQLCaptureJob, error) {
	var job MSSQLCaptureJob
	err := db.QueryRowContext(ctx, `SELECT CONVERT(varchar(36),job_id), pollinginterval, continuous FROM msdb.dbo.cdc_jobs WHERE database_id=DB_ID() AND job_type=N'capture'`).Scan(&job.jobID, &job.PollingInterval, &job.Continuous)
	if errors.Is(err, sql.ErrNoRows) {
		return job, errors.New("源库没有 CDC 捕获作业，请先启用数据库与表 CDC")
	}
	if err != nil {
		return job, err
	}
	err = db.QueryRowContext(ctx, `SELECT CASE WHEN EXISTS (SELECT 1 FROM msdb.dbo.sysjobactivity WHERE job_id=CONVERT(uniqueidentifier,@p1) AND session_id=(SELECT MAX(session_id) FROM msdb.dbo.syssessions) AND start_execution_date IS NOT NULL AND stop_execution_date IS NULL) THEN 1 ELSE 0 END`, job.jobID).Scan(&job.Running)
	job.CollectedAt = time.Now().UTC().Format(time.RFC3339Nano)
	return job, err
}

func (c *Controller) enrichMSSQLCaptureJob(task Task, job MSSQLCaptureJob) MSSQLCaptureJob {
	job.SourceAddress, job.SourceDatabase = task.Source.Address, task.Source.Database
	job.ManagedTasks = []map[string]string{}
	for _, t := range c.mssqlSourceTasks(task) {
		job.ManagedTasks = append(job.ManagedTasks, map[string]string{"id": t.ID, "name": t.Name})
	}
	return job
}

func (c *Controller) MSSQLCaptureJob(ctx context.Context, id string) (MSSQLCaptureJob, error) {
	db, task, err := c.mssqlCaptureJobDB(ctx, id)
	if err != nil {
		return MSSQLCaptureJob{}, err
	}
	defer db.Close()
	job, err := readMSSQLCaptureJob(ctx, db)
	if err != nil {
		return job, redactDBError(err, task.Source.Password)
	}
	return c.enrichMSSQLCaptureJob(task, job), nil
}

type captureJobOperations struct {
	change func(context.Context, int) error
	stop   func(context.Context) error
	start  func(context.Context) error
	read   func(context.Context) (MSSQLCaptureJob, error)
}

// SQL Agent stops asynchronously. Wait for the actual job, not a fixed sleep;
// after a cancellation/failure, try to leave a previously running job running.
func restartMSSQLCaptureJob(ctx context.Context, before MSSQLCaptureJob, interval int, op captureJobOperations) (job MSSQLCaptureJob, err error) {
	if err = op.change(ctx, interval); err != nil {
		return
	}
	stopAttempted := false
	defer func() {
		if err == nil || !before.Running || !stopAttempted {
			return
		}
		recovery, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		current, checkErr := op.read(recovery)
		for checkErr == nil && current.Running && recovery.Err() == nil {
			if waitErr := waitCaptureJob(recovery); waitErr != nil {
				checkErr = waitErr
				break
			}
			current, checkErr = op.read(recovery)
		}
		if checkErr != nil || !current.Running {
			if startErr := op.start(recovery); startErr != nil {
				err = fmt.Errorf("%w；轮询设置可能已保存，恢复捕获作业失败：%v，请检查 SQL Agent 并启动捕获作业", err, startErr)
			}
		}
	}()
	if before.Running {
		stopAttempted = true
		if err = op.stop(ctx); err != nil {
			return
		}
		for {
			job, err = op.read(ctx)
			if err != nil {
				return
			}
			if !job.Running {
				break
			}
			if err = waitCaptureJob(ctx); err != nil {
				return
			}
		}
	}
	if err = op.start(ctx); err != nil {
		return
	}
	for {
		job, err = op.read(ctx)
		if err != nil {
			return
		}
		if job.Running {
			break
		}
		if err = waitCaptureJob(ctx); err != nil {
			return
		}
	}
	if job.PollingInterval != interval {
		err = errors.New("捕获作业轮询配置被其他操作修改，请重新读取后确认")
	}
	return
}

func waitCaptureJob(ctx context.Context) error {
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (c *Controller) UpdateMSSQLCaptureJob(ctx context.Context, id string, config MSSQLCaptureJobConfig) (MSSQLCaptureJob, error) {
	if err := config.validate(); err != nil {
		return MSSQLCaptureJob{}, err
	}
	c.captureMu.Lock()
	defer c.captureMu.Unlock()
	db, task, err := c.mssqlCaptureJobDB(ctx, id)
	if err != nil {
		return MSSQLCaptureJob{}, err
	}
	defer db.Close()
	before, err := readMSSQLCaptureJob(ctx, db)
	if err != nil {
		return before, redactDBError(err, task.Source.Password)
	}
	if !before.Continuous {
		return before, errors.New("捕获作业未开启连续采集，请由 DBA 检查 continuous 设置")
	}
	if before.PollingInterval != config.ExpectedPollingInterval {
		return before, errors.New("源库轮询间隔已变化，请重新读取当前设置后保存")
	}
	detail := fmt.Sprintf("task=%s pollinginterval=%d->%d restart_capture_job=true", id, before.PollingInterval, config.PollingInterval)
	if err := c.auditMSSQLCapture("capture_job.configure.prepare", mssqlSourceKey(task), "", "", detail); err != nil {
		return before, err
	}
	exec := func(ctx context.Context, query string, args ...any) error {
		_, err := db.ExecContext(ctx, query, args...)
		return err
	}
	op := captureJobOperations{
		change: func(ctx context.Context, interval int) error {
			return exec(ctx, `EXEC sys.sp_cdc_change_job @job_type=N'capture', @pollinginterval=@p1`, interval)
		},
		stop:  func(ctx context.Context) error { return exec(ctx, `EXEC sys.sp_cdc_stop_job @job_type=N'capture'`) },
		start: func(ctx context.Context) error { return exec(ctx, `EXEC sys.sp_cdc_start_job @job_type=N'capture'`) },
		read:  func(ctx context.Context) (MSSQLCaptureJob, error) { return readMSSQLCaptureJob(ctx, db) },
	}
	job, err := restartMSSQLCaptureJob(ctx, before, config.PollingInterval, op)
	if err != nil {
		clean := redactDBError(err, task.Source.Password)
		_ = c.auditMSSQLCapture("capture_job.configure.failed", mssqlSourceKey(task), "", "", detail+": "+clean.Error())
		return job, fmt.Errorf("源库 CDC 捕获作业配置未完成（需要源库作业管理权限）：%w", clean)
	}
	if err := c.auditMSSQLCapture("capture_job.configure.succeeded", mssqlSourceKey(task), "", "", detail); err != nil {
		return job, fmt.Errorf("源库配置已生效，但完成审计写入失败：%w", err)
	}
	return c.enrichMSSQLCaptureJob(task, job), nil
}
