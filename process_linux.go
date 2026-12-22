//go:build linux

package metrik

import (
	"bufio"
	"fmt"
	"os"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

// PollValues refreshes p.Set with this process's current values: CPU time
// and page faults from getrusage(2), memory and thread count from
// /proc/self/status, I/O counters from /proc/self/io, open file descriptors
// from /proc/self/fd and their limit from getrlimit(2).
func (p *ProcessMetrics) PollValues() error {
	var ru unix.Rusage
	if err := unix.Getrusage(unix.RUSAGE_SELF, &ru); err != nil {
		return fmt.Errorf("metrik: getrusage: %w", err)
	}
	userSeconds := float64(ru.Utime.Sec) + float64(ru.Utime.Usec)/1e6
	sysSeconds := float64(ru.Stime.Sec) + float64(ru.Stime.Usec)/1e6
	p.cpuSecondsUser.Set(userSeconds)
	p.cpuSecondsSystem.Set(sysSeconds)
	p.cpuSecondsTotal.Set(userSeconds + sysSeconds)
	p.majorPagefaults.Set(uint64(ru.Majflt))
	p.minorPagefaults.Set(uint64(ru.Minflt))

	status, err := readProcStatus()
	if err != nil {
		return err
	}
	p.virtualMemory.Set(float64(status["VmSize"]))
	p.virtualMemoryPeak.Set(float64(status["VmPeak"]))
	p.residentMemory.Set(float64(status["VmRSS"]))
	p.residentMemoryPeak.Set(float64(status["VmHWM"]))
	// RssAnon/RssFile/RssShmem are Linux 4.5+; a kernel too old to report
	// them just leaves these three at zero rather than failing the poll.
	p.residentMemoryAnon.Set(float64(status["RssAnon"]))
	p.residentMemoryFile.Set(float64(status["RssFile"]))
	p.residentMemoryShared.Set(float64(status["RssShmem"]))
	p.numThreads.Set(float64(status["Threads"]))

	io, err := readProcIO()
	if err != nil {
		return err
	}
	p.ioReadBytes.Set(io["rchar"])
	p.ioWrittenBytes.Set(io["wchar"])
	p.ioReadSyscalls.Set(io["syscr"])
	p.ioWriteSyscalls.Set(io["syscw"])
	p.ioStorageReadBytes.Set(io["read_bytes"])
	p.ioStorageWrittenBytes.Set(io["write_bytes"])

	// The directory's own descriptor is counted too, as client_golang and
	// VictoriaMetrics/metrics count it.
	fds, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return fmt.Errorf("metrik: reading /proc/self/fd: %w", err)
	}
	p.openFDs.Set(float64(len(fds)))
	var nofile unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &nofile); err != nil {
		return fmt.Errorf("metrik: getrlimit RLIMIT_NOFILE: %w", err)
	}
	p.maxFDs.Set(float64(nofile.Cur))
	return nil
}

// wantProcStatusFields are the /proc/self/status keys PollValues reads --
// every other line in the file is skipped.
var wantProcStatusFields = map[string]bool{
	"VmPeak": true, "VmSize": true, "VmHWM": true, "VmRSS": true,
	"RssAnon": true, "RssFile": true, "RssShmem": true, "Threads": true,
}

// readProcStatus parses the "Key:\tValue[ kB]" lines of /proc/self/status
// this package needs, converting a " kB" value to bytes. A field this
// process's kernel doesn't report (see PollValues) is simply absent from
// the result, reading back as 0.
func readProcStatus() (map[string]uint64, error) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return nil, fmt.Errorf("metrik: opening /proc/self/status: %w", err)
	}
	defer f.Close()

	out := make(map[string]uint64, len(wantProcStatusFields))
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, rest, ok := strings.Cut(sc.Text(), ":")
		if !ok || !wantProcStatusFields[key] {
			continue
		}
		fields := strings.Fields(rest)
		if len(fields) == 0 {
			continue
		}
		n, err := strconv.ParseUint(fields[0], 10, 64)
		if err != nil {
			return nil, fmt.Errorf("metrik: /proc/self/status: parsing %s: %w", key, err)
		}
		if len(fields) > 1 && fields[1] == "kB" {
			n *= 1024
		}
		out[key] = n
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("metrik: reading /proc/self/status: %w", err)
	}
	return out, nil
}

// readProcIO parses the "key: value" lines of /proc/self/io.
func readProcIO() (map[string]uint64, error) {
	f, err := os.Open("/proc/self/io")
	if err != nil {
		return nil, fmt.Errorf("metrik: opening /proc/self/io: %w", err)
	}
	defer f.Close()

	out := make(map[string]uint64, 6)
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		key, rest, ok := strings.Cut(sc.Text(), ":")
		if !ok {
			continue
		}
		n, err := strconv.ParseUint(strings.TrimSpace(rest), 10, 64)
		if err != nil {
			return nil, fmt.Errorf("metrik: /proc/self/io: parsing %s: %w", key, err)
		}
		out[key] = n
	}
	if err := sc.Err(); err != nil {
		return nil, fmt.Errorf("metrik: reading /proc/self/io: %w", err)
	}
	return out, nil
}
