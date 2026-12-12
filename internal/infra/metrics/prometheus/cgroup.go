package prometheus

import (
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	prom "github.com/prometheus/client_golang/prometheus"
)

// cgroupCollector reads the process's own cgroup and its mounts at scrape time.
// This covers FFmpeg/FFprobe descendants without recording host-wide process data.
type cgroupCollector struct {
	procRoot               string
	cpu, memory, available *prom.Desc
}

func newCgroupCollector() *cgroupCollector {
	procRoot := ""
	if runtime.GOOS == "linux" {
		procRoot = "/proc/self"
	}
	return cgroupCollectorForProc(procRoot)
}

func cgroupCollectorForProc(procRoot string) *cgroupCollector {
	return &cgroupCollector{
		procRoot:  procRoot,
		cpu:       prom.NewDesc("vms_convert_cgroup_cpu_usage_seconds_total", "CPU consumida pelo cgroup atual e seus descendentes, em segundos.", nil, nil),
		memory:    prom.NewDesc("vms_convert_cgroup_memory_usage_bytes", "Memória usada pelo cgroup atual e seus descendentes, incluindo cache, em bytes.", nil, nil),
		available: prom.NewDesc("vms_convert_cgroup_resource_available", "Recurso do cgroup atual pôde ser identificado e lido (1 sim, 0 não).", []string{"resource"}, nil),
	}
}

func (c *cgroupCollector) Describe(ch chan<- *prom.Desc) {
	ch <- c.cpu
	ch <- c.memory
	ch <- c.available
}

func (c *cgroupCollector) Collect(ch chan<- prom.Metric) {
	var cpu, memory float64
	var cpuOK, memoryOK bool
	if c.procRoot != "" {
		cpu, cpuOK, memory, memoryOK = readCgroupUsage(c.procRoot)
	}
	if cpuOK {
		ch <- prom.MustNewConstMetric(c.cpu, prom.CounterValue, cpu)
	}
	if memoryOK {
		ch <- prom.MustNewConstMetric(c.memory, prom.GaugeValue, memory)
	}
	for _, item := range []struct {
		name string
		ok   bool
	}{{"cpu", cpuOK}, {"memory", memoryOK}} {
		value := 0.0
		if item.ok {
			value = 1
		}
		ch <- prom.MustNewConstMetric(c.available, prom.GaugeValue, value, item.name)
	}
}

type cgroupLocation struct {
	dir string
	// Root in both views is ambiguous: it may be the host, not a container.
	ambiguousRoot bool
}

func readCgroupUsage(procRoot string) (float64, bool, float64, bool) {
	ns, err := os.Readlink(filepath.Join(procRoot, "ns", "cgroup"))
	return readCgroupUsageInNamespace(procRoot, err == nil && isolatedCgroupNamespace(ns))
}

// The initial cgroup namespace is assigned this inode by the Linux kernel.
// A noninitial namespace alone does not prove a limit, so ambiguous roots
// must additionally have an observable resource limit below.
func isolatedCgroupNamespace(link string) bool {
	if !strings.HasPrefix(link, "cgroup:[") || !strings.HasSuffix(link, "]") {
		return false
	}
	value := strings.TrimSuffix(strings.TrimPrefix(link, "cgroup:["), "]")
	inode, err := strconv.ParseUint(value, 10, 64)
	return err == nil && inode != 0 && inode != 0xEFFFFFFB
}

func readCgroupUsageInNamespace(procRoot string, isolated bool) (float64, bool, float64, bool) {
	membership, err := os.ReadFile(filepath.Join(procRoot, "cgroup"))
	if err != nil {
		return 0, false, 0, false
	}
	mountinfo, err := os.ReadFile(filepath.Join(procRoot, "mountinfo"))
	if err != nil {
		return 0, false, 0, false
	}
	if loc, ok := findCgroup(string(membership), string(mountinfo), ""); ok {
		if loc.ambiguousRoot && (!isolated || !cgroupV2Restricted(loc.dir)) {
			return 0, false, 0, false
		}
		cpu, cpuOK := readCPUStat(filepath.Join(loc.dir, "cpu.stat"))
		mem, memOK := readUintFile(filepath.Join(loc.dir, "memory.current"))
		return cpu, cpuOK, mem, memOK
	}
	var cpu, mem float64
	var cpuOK, memOK bool
	if loc, ok := findCgroup(string(membership), string(mountinfo), "cpuacct"); ok && (!loc.ambiguousRoot || (isolated && cgroupV1CPURestricted(loc.dir))) {
		var ns float64
		ns, cpuOK = readUintFile(filepath.Join(loc.dir, "cpuacct.usage"))
		cpu = ns / 1e9
	}
	if loc, ok := findCgroup(string(membership), string(mountinfo), "memory"); ok && (!loc.ambiguousRoot || (isolated && cgroupV1MemoryRestricted(loc.dir))) {
		mem, memOK = readUintFile(filepath.Join(loc.dir, "memory.usage_in_bytes"))
	}
	return cpu, cpuOK, mem, memOK
}

// findCgroup maps the process membership through the mount's root; no host
// stats are used when the proc files or the correct controller are unavailable.
func findCgroup(membership, mountinfo, controller string) (cgroupLocation, bool) {
	group := ""
	for _, line := range strings.Split(membership, "\n") {
		fields := strings.SplitN(line, ":", 3)
		if len(fields) != 3 {
			continue
		}
		if (controller == "" && fields[1] == "") || (controller != "" && containsCSV(fields[1], controller)) {
			// A path outside the cgroup namespace can contain '..'. It cannot
			// safely be mapped through this namespace's mount point.
			for _, component := range strings.Split(fields[2], "/") {
				if component == ".." {
					return cgroupLocation{}, false
				}
			}
			group = path.Clean(fields[2])
			break
		}
	}
	if !strings.HasPrefix(group, "/") {
		return cgroupLocation{}, false
	}
	for _, line := range strings.Split(mountinfo, "\n") {
		before, after, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		left, right := strings.Fields(before), strings.Fields(after)
		if len(left) < 5 || len(right) < 3 {
			continue
		}
		if controller == "" && right[0] != "cgroup2" {
			continue
		}
		if controller != "" && (right[0] != "cgroup" || !containsCSV(right[2], controller)) {
			continue
		}
		root := path.Clean(unescapeMountField(left[3]))
		if !strings.HasPrefix(root, "/") {
			continue
		}
		var relative string
		switch {
		case group == root:
		case root == "/":
			relative = strings.TrimPrefix(group, "/")
		case strings.HasPrefix(group, root+"/"):
			relative = strings.TrimPrefix(group, root+"/")
		default:
			continue
		}
		return cgroupLocation{dir: filepath.Join(filepath.FromSlash(unescapeMountField(left[4])), filepath.FromSlash(relative)), ambiguousRoot: group == "/" && root == "/"}, true
	}
	return cgroupLocation{}, false
}

func containsCSV(value, item string) bool {
	for _, part := range strings.Split(value, ",") {
		if part == item {
			return true
		}
	}
	return false
}

var mountEscapes = strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`)

func unescapeMountField(value string) string { return mountEscapes.Replace(value) }

func readUintFile(name string) (float64, bool) {
	data, err := os.ReadFile(name)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	return float64(n), err == nil
}

func readCPUStat(name string) (float64, bool) {
	data, err := os.ReadFile(name)
	if err != nil {
		return 0, false
	}
	for _, line := range strings.Split(string(data), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 2 && fields[0] == "usage_usec" {
			value, err := strconv.ParseUint(fields[1], 10, 64)
			return float64(value) / 1e6, err == nil
		}
	}
	return 0, false
}

func cgroupV2Restricted(dir string) bool {
	if limit, ok := readUintFile(filepath.Join(dir, "memory.max")); ok && limit > 0 {
		return true
	}
	data, err := os.ReadFile(filepath.Join(dir, "cpu.max"))
	if err != nil {
		return false
	}
	fields := strings.Fields(string(data))
	if len(fields) != 2 {
		return false
	}
	quota, err := strconv.ParseUint(fields[0], 10, 64)
	return err == nil && quota > 0
}

func cgroupV1MemoryRestricted(dir string) bool {
	limit, ok := readUintFile(filepath.Join(dir, "memory.limit_in_bytes"))
	return ok && limit > 0 && limit < 1<<60
}

func cgroupV1CPURestricted(dir string) bool {
	quota, ok := readUintFile(filepath.Join(dir, "cpu.cfs_quota_us"))
	return ok && quota > 0
}
