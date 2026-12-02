package facts

import (
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"

	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
)

const (
	// maxCpus bounds the topology scan: one directory per possible CPU.
	maxCpus = 4096
	// kHzPerMHz converts the cpufreq files, which count kilohertz.
	kHzPerMHz = 1000
)

// collectCPU reports the processor identity of the machine at root:
// model and vendor from /proc/cpuinfo, topology and frequencies from
// sysfs. nil when nothing at all could be read.
func collectCPU(root string) *agentpb.Facts_Cpu {
	r, err := os.OpenRoot(root)
	if err != nil {
		return nil
	}
	defer func() { _ = r.Close() }()
	cpu := &agentpb.Facts_Cpu{}
	cpu.ModelName, cpu.VendorId = cpuInfo(r)
	cpu.Sockets, cpu.CoresPerSocket, cpu.ThreadsPerCore = topology(r)
	cpu.BaseMhz, cpu.MaxMhz = cpuFrequency(r)
	cpu.NumaNodes = countDirs(r, "sys/devices/system/node", "node")
	if cpu.ModelName == "" && cpu.Sockets == 0 && cpu.NumaNodes == 0 {
		return nil
	}
	return cpu
}

// system reports who presents the machine and whether it is a VM at all:
// the DMI system vendor (else /sys/hypervisor/type) and the CPU's own
// "hypervisor" flag.
func system(root string) (vendor string, virtualized bool) {
	r, err := os.OpenRoot(root)
	if err != nil {
		return "", false
	}
	defer func() { _ = r.Close() }()
	return firstNonEmpty(readTrim(r, "sys/class/dmi/id/sys_vendor"), readTrim(r, "sys/hypervisor/type")), cpuHasHypervisorFlag(r)
}

// cpuInfo reads the model name and the vendor id of the first processor
// /proc/cpuinfo describes.
func cpuInfo(r *os.Root) (model, vendor string) {
	for line := range lines(r, "proc/cpuinfo") {
		if model != "" && vendor != "" {
			return model, vendor
		}
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "model name":
			model = strings.TrimSpace(value)
		case "vendor_id":
			vendor = strings.TrimSpace(value)
		}
	}
	return model, vendor
}

// cpuHasHypervisorFlag reports whether any processor's flags carry
// "hypervisor" — the CPU telling its guest that it is one.
func cpuHasHypervisorFlag(r *os.Root) bool {
	for line := range lines(r, "proc/cpuinfo") {
		key, value, ok := strings.Cut(line, ":")
		if ok && strings.TrimSpace(key) == "flags" && hasToken(value, "hypervisor") {
			return true
		}
	}
	return false
}

// topology counts sockets, the cores of one socket and the threads of one
// core from sysfs: a socket is a distinct physical package, a core a
// (package, core id) pair, and the threads of a core are its siblings. A
// hypervisor that reports no core ids leaves the counting to /proc/cpuinfo
// ("cpu cores" is per socket there, "siblings" the socket's threads).
func topology(r *os.Root) (sockets, coresPerSocket, threadsPerCore uint32) {
	packages, cores := map[string]struct{}{}, map[string]struct{}{}
	noCoreIDs := false
	for _, name := range readDir(r, "sys/devices/system/cpu") {
		topo := path.Join("sys/devices/system/cpu", name, "topology")
		if _, err := r.Stat(topo); err != nil {
			continue
		}
		pkg := readTrim(r, path.Join(topo, "physical_package_id"))
		core := readTrim(r, path.Join(topo, "core_id"))
		packages[pkg] = struct{}{}
		if core == "" {
			noCoreIDs = true
		}
		cores[pkg+"/"+core] = struct{}{}
		if threadsPerCore == 0 && core != "" {
			threadsPerCore = listLen(readTrim(r, path.Join(topo, "thread_siblings_list")))
		}
	}
	sockets = count(packages)
	if sockets == 0 {
		return 0, 0, 0
	}
	if noCoreIDs {
		reported, siblings := cpuInfoCounts(r)
		if reported == 0 {
			return sockets, 0, 0
		}
		return sockets, reported, max(siblings/reported, 1)
	}
	return sockets, count(cores) / sockets, threadsPerCore
}

// count is the size of a sysfs-derived set, bounded by the CPU scan.
func count(set map[string]struct{}) uint32 {
	var n uint32
	for range set {
		if n == maxCpus {
			break
		}
		n++
	}
	return n
}

// cpuInfoCounts reads "cpu cores" and "siblings" from /proc/cpuinfo: the
// cores of one socket and its threads.
func cpuInfoCounts(r *os.Root) (cores, siblings uint32) {
	for line := range lines(r, "proc/cpuinfo") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "cpu cores":
			cores = parseUint(value)
		case "siblings":
			siblings = parseUint(value)
		}
		if cores != 0 && siblings != 0 {
			return cores, siblings
		}
	}
	return cores, siblings
}

func parseUint(value string) uint32 {
	n, err := strconv.ParseUint(strings.TrimSpace(value), 10, 32)
	if err != nil {
		return 0
	}
	return uint32(n)
}

// cpuFrequency reads the base and the maximum frequency of the first CPU
// from cpufreq, in MHz. Both are 0 without cpufreq — common on VMs.
func cpuFrequency(r *os.Root) (base, max uint32) {
	dir := "sys/devices/system/cpu/cpu0/cpufreq"
	return kHzToMHz(readTrim(r, path.Join(dir, "base_frequency"))), kHzToMHz(readTrim(r, path.Join(dir, "cpuinfo_max_freq")))
}

func kHzToMHz(kHz string) uint32 {
	n, err := strconv.ParseUint(kHz, 10, 64)
	if err != nil {
		return 0
	}
	return uint32(min(n/kHzPerMHz, 1<<32-1))
}

// countDirs counts the subdirectories of dir whose name starts with
// prefix.
func countDirs(r *os.Root, dir, prefix string) uint32 {
	var n uint32
	for _, name := range readDir(r, dir) {
		if strings.HasPrefix(name, prefix) {
			if info, err := r.Stat(filepath.Join(dir, name)); err == nil && info.IsDir() {
				n++
			}
		}
	}
	return n
}

// listLen counts the entries of a sysfs list such as "0-3,8,10-11".
func listLen(list string) uint32 {
	var n uint32
	for _, part := range strings.Split(list, ",") {
		lo, hi, isRange := strings.Cut(part, "-")
		if !isRange {
			hi = lo
		}
		a, errA := strconv.ParseUint(lo, 10, 64)
		b, errB := strconv.ParseUint(hi, 10, 64)
		if errA != nil || errB != nil || b < a || b-a >= maxCpus {
			continue
		}
		n += uint32(b - a + 1)
		if n >= maxCpus {
			return maxCpus
		}
	}
	return n
}

// hasToken reports whether space-separated flags contain flag.
func hasToken(flags, flag string) bool {
	for _, f := range strings.Fields(flags) {
		if f == flag {
			return true
		}
	}
	return false
}

// lines yields the lines of a text file; nothing when it is unreadable.
func lines(r *os.Root, name string) func(func(string) bool) {
	return func(yield func(string) bool) {
		b, err := r.ReadFile(name)
		if err != nil {
			return
		}
		for line := range strings.SplitSeq(string(b), "\n") {
			if !yield(line) {
				return
			}
		}
	}
}
