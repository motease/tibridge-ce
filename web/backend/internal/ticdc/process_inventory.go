// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Command lines are private input only: never persist, log, or return them.
type sourceProcess struct {
	pid     int
	command string
}

type taskProcess struct {
	pid  int
	kind string
}

func commandFlagEquals(command, flag, value string) bool {
	for _, separator := range []string{" ", "="} {
		needle := "--" + flag + separator + value
		for offset := 0; offset < len(command); {
			index := strings.Index(command[offset:], needle)
			if index < 0 {
				break
			}
			index += offset
			end := index + len(needle)
			if (index == 0 || command[index-1] == ' ') && (end == len(command) || command[end] == ' ') {
				return true
			}
			offset = end
		}
	}
	return false
}

func taskProcessesInInventory(binary, dir string, t Task, inventory []sourceProcess) []taskProcess {
	var out []taskProcess
	for _, process := range inventory {
		// Match the installed engine or its adjacent helper (including legacy
		// helpers). A task name alone must never match another application.
		engineDir := filepath.Dir(binary)
		executables := []string{binary, filepath.Join(engineDir, "cdc-source"), filepath.Join(engineDir, "cdc-source.exe"), filepath.Join(engineDir, "web-scn-sync"),
			filepath.Join(engineDir, t.Engine+"-applier"), filepath.Join(engineDir, t.Engine+"-view-applier"),
			filepath.Join(engineDir, t.Engine+"-applier.exe"), filepath.Join(engineDir, t.Engine+"-view-applier.exe")}
		if nativeTiDBTask(t) {
			if exe, err := os.Executable(); err == nil {
				executables = append(executables, exe)
			}
		}
		engine := false
		for _, exe := range executables {
			if strings.HasPrefix(process.command, exe+" ") || strings.HasPrefix(process.command, "\""+exe+"\" ") {
				engine = true
				break
			}
		}
		if !engine || process.pid <= 0 {
			continue
		}
		if nativeTiDBTask(t) && targetEngine(t) != "tidb" && strings.Contains(process.command, " changefeed bootstrap-tidb ") &&
			commandFlagEquals(process.command, "changefeed-id", t.TiDBChangefeedID) {
			statePath := filepath.Join(dir, t.ID, nativeBootstrapFile)
			if commandFlagEquals(process.command, "state-file", statePath) || commandFlagEquals(process.command, "state-file", "\""+statePath+"\"") {
				out = append(out, taskProcess{pid: process.pid, kind: "bootstrap"})
				continue
			}
		}
		// Both kinds are checked even if an old task configuration no longer
		// lists that kind. Exact mapping paths also isolate different data dirs.
		for _, kind := range []string{"table", "view"} {
			mappingPath := filepath.Join(dir, t.ID, kind+"s.json")
			mappingMatch := commandFlagEquals(process.command, "mapping", mappingPath) ||
				commandFlagEquals(process.command, "mapping", "\""+mappingPath+"\"")
			if mappingMatch && (strings.HasPrefix(process.command, filepath.Join(engineDir, "web-scn-sync")+" ") || strings.Contains(process.command, " scn-sync ")) && commandFlagEquals(process.command, "applier-name", t.ID+"_"+kind) && commandFlagEquals(process.command, "source-id", t.Engine+":"+t.ID+":"+kind) {
				out = append(out, taskProcess{pid: process.pid, kind: "scn-" + kind})
				break
			}
			if mappingMatch && commandFlagEquals(process.command, "applier-name", t.ID+"_"+kind) &&
				commandFlagEquals(process.command, "source-id", t.Engine+":"+t.ID+":"+kind) {
				out = append(out, taskProcess{pid: process.pid, kind: kind})
				break
			}
			// Isolated workers use a coordinator-owned mapping and a distinct
			// checkpoint name. Match the entire cohort and mapping, not a task
			// name prefix, so a stale worker still blocks pause/restart.
			cohorts := regexp.MustCompile(`(?:^| )--applier-name(?:=| )` + regexp.QuoteMeta(t.ID+"_"+kind+".oi.") + `(base|[0-9a-f]{24})(?: |$)`).FindStringSubmatch(process.command)
			if len(cohorts) == 2 && commandFlagEquals(process.command, "source-id", t.Engine+":"+t.ID+":"+kind) {
				childMapping := filepath.Join(dir, t.ID, kind+"-objects.json."+cohorts[1]+".mapping.json")
				if commandFlagEquals(process.command, "mapping", childMapping) || commandFlagEquals(process.command, "mapping", "\""+childMapping+"\"") {
					out = append(out, taskProcess{pid: process.pid, kind: kind + ".oi." + cohorts[1]})
					break
				}
			}
		}
	}
	return out
}

func findTaskSourceProcesses(binary, dir string, t Task) ([]taskProcess, error) {
	inventory, err := sourceProcessInventory()
	if err != nil {
		return nil, err
	}
	return taskProcessesInInventory(binary, dir, t, inventory), nil
}

// Caller holds r.mu. This only detects and blocks; it never signals an
// arbitrary PID. Signals remain restricted to exec.Cmd children we own.
func (r *runner) residualTaskPIDs(t Task) ([]int, error) {
	owned := make(map[int]bool)
	for _, cmd := range r.processes[t.ID] {
		if cmd.Process != nil {
			owned[cmd.Process.Pid] = true
		}
	}
	seen := make(map[int]bool)
	if t.PID > 0 && !owned[t.PID] && processAlive(t.PID) {
		seen[t.PID] = true
	}
	for _, pid := range t.PIDs {
		if !owned[pid] && processAlive(pid) {
			seen[pid] = true
		}
	}
	processes, err := r.findTaskProcesses(t)
	if err != nil {
		// A process-table scan may fail transiently under load. Only a
		// fresh successful scan can clear the guard; never trust partial
		// output. Retain independently observed PIDs on persistent failure.
		time.Sleep(50 * time.Millisecond)
		processes, err = r.findTaskProcesses(t)
		if err != nil {
			processes = nil
		}
	}
	for _, p := range processes {
		if kind, _, child := strings.Cut(p.kind, ".oi."); child {
			// A live owned coordinator owns these children until its stop/wait
			// completes. Afterwards every survivor is a residual and blocks.
			if cmd := r.processes[t.ID][kind]; cmd != nil && cmd.Process != nil && processAlive(cmd.Process.Pid) {
				doc, stateErr := readObjectState(r.store, t, kind)
				if stateErr == nil {
					childOwned := false
					for _, obj := range doc.Objects {
						if obj.WorkerPID == p.pid {
							childOwned = true
						}
					}
					if childOwned {
						continue
					}
				}
			}
		}
		if !owned[p.pid] && processAlive(p.pid) {
			seen[p.pid] = true
		}
	}
	var pids []int
	for pid := range seen {
		pids = append(pids, pid)
	}
	sort.Ints(pids)
	return pids, err
}

func residualProcessError(operation string, pids []int, err error) error {
	if err != nil {
		// OS-tool errors can contain command lines. Do not expose their output.
		return fmt.Errorf("%s未完成：无法核实旧采集进程是否退出，请检查本机进程查询权限后重试", operation)
	}
	var labels []string
	for _, pid := range pids {
		labels = append(labels, strconv.Itoa(pid))
	}
	return fmt.Errorf("%s未完成：同任务旧进程 PID %s 仍在运行，请先处理残留进程以避免重复同步", operation, strings.Join(labels, ", "))
}

func (r *runner) requireNoResidualProcesses(t Task) error {
	pids, err := r.residualTaskPIDs(t)
	if err != nil || len(pids) > 0 {
		return residualProcessError("操作", pids, err)
	}
	return nil
}

func residualPIDMap(pids []int) map[string]int {
	if len(pids) == 0 {
		return nil
	}
	result := make(map[string]int, len(pids))
	for _, pid := range pids {
		result["residual_"+strconv.Itoa(pid)] = pid
	}
	return result
}
