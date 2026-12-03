//go:build darwin

package supervisor

import (
	"os/exec"
	"strconv"
	"strings"
)

// readProcessRSSMB returns resident set size in MiB on macOS via ps -o rss=.
func readProcessRSSMB(pid int) int64 {
	if pid <= 0 {
		return 0
	}
	out, err := exec.Command("ps", "-o", "rss=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0
	}
	kb, err := strconv.ParseInt(strings.TrimSpace(string(out)), 10, 64)
	if err != nil || kb <= 0 {
		return 0
	}
	return kb / 1024
}
