package facts

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"

	"google.golang.org/protobuf/proto"

	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
)

// cpuMachine builds a fake /proc/cpuinfo and sysfs under a temporary root
// from the given files.
func cpuMachine(t testing.TB, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, content := range files {
		full := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(full), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// topologyFiles describes cpus of one socket with their core ids and
// siblings.
func topologyFiles(cpus int, withCoreIDs bool) map[string]string {
	files := map[string]string{}
	for i := range cpus {
		topo := "sys/devices/system/cpu/cpu" + strconv.Itoa(i) + "/topology/"
		files[topo+"physical_package_id"] = "0\n"
		// Two threads per core: a core's siblings list each other.
		siblings := strconv.Itoa(i) + "," + strconv.Itoa(i+1)
		if i%2 == 1 {
			siblings = strconv.Itoa(i-1) + "," + strconv.Itoa(i)
		}
		files[topo+"thread_siblings_list"] = siblings + "\n"
		if withCoreIDs {
			files[topo+"core_id"] = strconv.Itoa(i/2) + "\n"
		}
	}
	return files
}

// The processor identity is read from /proc/cpuinfo and sysfs; a field
// its source lacks stays empty, never an error.
func TestCollectCPU(t *testing.T) {
	t.Parallel()
	const cpuinfo = "processor\t: 0\nvendor_id\t: GenuineIntel\nflags\t\t: fpu hypervisor lm\nmodel name\t: Intel(R) Xeon(R) Gold 6248\n"
	cases := []struct {
		name    string
		cpus    int // logical CPUs the fake sysfs has; 0 builds no topology
		coreIDs bool
		extra   map[string]string
		want    *agentpb.Facts_Cpu
	}{
		{name: "nothing to read"},
		{
			name: "one socket, 2 cores, 2 threads, cpufreq, 2 NUMA nodes",
			cpus: 4, coreIDs: true,
			extra: map[string]string{
				"proc/cpuinfo": cpuinfo,
				"sys/devices/system/cpu/cpu0/cpufreq/base_frequency":   "2500000\n",
				"sys/devices/system/cpu/cpu0/cpufreq/cpuinfo_max_freq": "3500000\n",
				"sys/devices/system/node/node0/.keep":                  "", "sys/devices/system/node/node1/.keep": "",
			},
			want: &agentpb.Facts_Cpu{ModelName: "Intel(R) Xeon(R) Gold 6248", VendorId: "GenuineIntel", Sockets: 1, CoresPerSocket: 2, ThreadsPerCore: 2, BaseMhz: 2500, MaxMhz: 3500, NumaNodes: 2},
		},
		{
			name: "no core ids and no cpufreq: cpuinfo counts the cores",
			cpus: 2, coreIDs: false,
			extra: map[string]string{"proc/cpuinfo": "cpu cores\t: 2\nsiblings\t: 2\n"},
			want:  &agentpb.Facts_Cpu{Sockets: 1, CoresPerSocket: 2, ThreadsPerCore: 1},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			files := map[string]string{}
			if c.cpus > 0 {
				files = topologyFiles(c.cpus, c.coreIDs)
			}
			for name, content := range c.extra {
				files[name] = content
			}
			got := collectCPU(cpuMachine(t, files))
			if c.cpus == 0 {
				if got != nil {
					t.Fatalf("cpu = %+v, want none", got)
				}
				return
			}
			if got == nil || !proto.Equal(got, c.want) {
				t.Fatalf("cpu = %+v, want %+v", got, c.want)
			}
		})
	}
}

func TestSystem(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name        string
		files       map[string]string
		vendor      string
		virtualized bool
	}{
		{name: "bare metal", files: map[string]string{"proc/cpuinfo": "flags\t: fpu lm\n"}},
		{name: "DMI vendor and the hypervisor flag", files: map[string]string{"sys/class/dmi/id/sys_vendor": "Amazon EC2\n", "proc/cpuinfo": "flags\t: fpu hypervisor lm\n"}, vendor: "Amazon EC2", virtualized: true},
		{name: "no DMI: /sys/hypervisor/type", files: map[string]string{"sys/hypervisor/type": "xen\n"}, vendor: "xen"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			vendor, virtualized := system(cpuMachine(t, c.files))
			if vendor != c.vendor || virtualized != c.virtualized {
				t.Fatalf("vendor %q virtualized %v, want %q %v", vendor, virtualized, c.vendor, c.virtualized)
			}
		})
	}
}

func TestListLen(t *testing.T) {
	t.Parallel()
	for _, c := range []struct {
		list string
		want uint32
	}{
		{"0", 1}, {"0,2", 2}, {"0-3", 4}, {"0-3,8,10-11", 7}, {"", 0}, {"5-3", 0}, {"x", 0},
	} {
		if got := listLen(c.list); got != c.want {
			t.Errorf("listLen(%q) = %d, want %d", c.list, got, c.want)
		}
	}
}

func BenchmarkCollectCPU(b *testing.B) {
	files := topologyFiles(8, true)
	files["proc/cpuinfo"] = "model name\t: x\nvendor_id\t: y\n"
	root := cpuMachine(b, files)
	for b.Loop() {
		collectCPU(root)
	}
}
