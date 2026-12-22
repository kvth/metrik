//go:build !linux

package metrik

import (
	"fmt"
	"runtime"
)

// PollValues is unsupported outside Linux: ProcessMetrics reads getrusage(2)
// and /proc/self, neither portable. Set is left exactly as NewProcessMetrics
// left it (zero, except startTimeSeconds).
func (p *ProcessMetrics) PollValues() error {
	return fmt.Errorf("metrik: ProcessMetrics.PollValues is not supported on %s", runtime.GOOS)
}
