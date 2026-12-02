// Package facts collects the bounded machine inventory reported in the
// session Hello. Standard library and /proc only — no external programs.
package facts

import (
	"math"
	"net"
	"os"
	"runtime"
	"strings"

	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
)

const maxAddresses = 32

// Collect gathers the machine facts. Collection is best-effort: a field
// that cannot be read is left empty, never an error — facts must not
// keep an agent from connecting.
func Collect() *agentpb.Facts {
	f := &agentpb.Facts{
		Os:   runtime.GOOS,
		Arch: runtime.GOARCH,
		Cpus: uint32(min(runtime.NumCPU(), math.MaxUint16)), //nolint:gosec // clamped to MaxUint16 right here
	}
	if hostname, err := os.Hostname(); err == nil {
		f.Hostname = hostname
	}
	f.MemoryBytes = totalMemoryBytes()
	f.Addresses = collectAddresses()
	f.Interfaces = collectInterfaces()
	f.OsReleaseId, f.OsReleaseLike, f.OsReleaseVersion = osRelease()
	f.Disks = collectDisks("/")
	f.KernelRelease = kernelRelease("/")
	f.Cpu = collectCPU("/")
	f.SystemVendor, f.Virtualized = system("/")
	return f
}

// kernelRelease is the running kernel ("6.8.0-45-generic"), from the
// filesystem at root; empty where there is no /proc (not Linux).
func kernelRelease(root string) string {
	r, err := os.OpenRoot(root)
	if err != nil {
		return ""
	}
	defer func() { _ = r.Close() }()
	return readTrim(r, "proc/sys/kernel/osrelease")
}

// collectInterfaces reports every up interface WITH its name — the
// honest form: the consumer filters docker0/br-*/veth* by name instead
// of guessing which address is real by its shape.
func collectInterfaces() []*agentpb.Facts_Interface {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []*agentpb.Facts_Interface
	total := 0
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		entry := &agentpb.Facts_Interface{Name: iface.Name}
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok || ipNet.IP.IsLinkLocalUnicast() {
				continue
			}
			entry.Addresses = append(entry.Addresses, ipNet.IP.String())
			total++
			if total == maxAddresses {
				break
			}
		}
		if len(entry.Addresses) > 0 {
			out = append(out, entry)
		}
		if total == maxAddresses {
			break
		}
	}
	return out
}

// osRelease reads the distribution identity — what a library needs to
// pick a package manager instead of guessing apt.
func osRelease() (id, like, version string) {
	raw, err := os.ReadFile("/etc/os-release")
	if err != nil {
		return "", "", ""
	}
	for _, line := range strings.Split(string(raw), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		value = strings.Trim(value, `"`)
		switch key {
		case "ID":
			id = value
		case "ID_LIKE":
			like = value
		case "VERSION_ID":
			version = value
		}
	}
	return id, like, version
}

func collectAddresses() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []string
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, addr := range addrs {
			ipNet, ok := addr.(*net.IPNet)
			if !ok || ipNet.IP.IsLinkLocalUnicast() {
				continue
			}
			out = append(out, ipNet.IP.String())
			if len(out) == maxAddresses {
				return out
			}
		}
	}
	return out
}
