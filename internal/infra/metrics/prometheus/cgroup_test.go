package prometheus

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	prom "github.com/prometheus/client_golang/prometheus"
)

func TestCgroupV2UsesMembershipAndMountRoot(t *testing.T) {
	proc, mount := t.TempDir(), t.TempDir()
	writeFixture(t, proc, "cgroup", "0::/kubepods/pod-a/container-x\n")
	writeFixture(t, proc, "mountinfo", mountLine("/kubepods/pod-a", mount, "cgroup2", "rw"))
	writeFixture(t, mount, "container-x/cpu.stat", "usage_usec 2500000\nuser_usec 1200000\n")
	writeFixture(t, mount, "container-x/memory.current", "128\n")
	cpu, cpuOK, memory, memoryOK := readCgroupUsage(proc)
	if !cpuOK || cpu != 2.5 || !memoryOK || memory != 128 {
		t.Fatalf("cpu=%v (%v), memory=%v (%v)", cpu, cpuOK, memory, memoryOK)
	}
}

func TestCgroupAmbiguousRootRequiresAnActualLimit(t *testing.T) {
	proc, mount := t.TempDir(), t.TempDir()
	writeFixture(t, proc, "cgroup", "0::/\n")
	writeFixture(t, proc, "mountinfo", mountLine("/", mount, "cgroup2", "rw"))
	writeFixture(t, mount, "cpu.stat", "usage_usec 1000000\n")
	writeFixture(t, mount, "memory.current", "2048\n")
	writeFixture(t, mount, "cpu.max", "max 100000\n")
	writeFixture(t, mount, "memory.max", "max\n")
	_, cpuOK, _, memoryOK := readCgroupUsageInNamespace(proc, true)
	if cpuOK || memoryOK {
		t.Fatal("must not export an ambiguous unlimited host root")
	}
	writeFixture(t, mount, "memory.max", "4096\n")
	_, cpuOK, _, memoryOK = readCgroupUsageInNamespace(proc, false)
	if cpuOK || memoryOK {
		t.Fatal("finite host root must not be reported as a container")
	}
	cpu, cpuOK, memory, memoryOK := readCgroupUsageInNamespace(proc, true)
	if !cpuOK || cpu != 1 || !memoryOK || memory != 2048 {
		t.Fatalf("limited namespace: cpu=%v (%v), memory=%v (%v)", cpu, cpuOK, memory, memoryOK)
	}
}

func TestCgroupNamespaceIdentification(t *testing.T) {
	for _, tc := range []struct {
		link     string
		isolated bool
	}{
		{"cgroup:[4026531835]", false}, // Linux initial cgroup namespace.
		{"cgroup:[4026533000]", true},
		{"cgroup:[0]", false},
		{"pid:[4026533000]", false},
		{"", false},
	} {
		if isolatedCgroupNamespace(tc.link) != tc.isolated {
			t.Errorf("namespace %q", tc.link)
		}
	}
}

func TestCgroupV1SeparateControllersAndMissingMetric(t *testing.T) {
	proc, cpuMount, memoryMount := t.TempDir(), t.TempDir(), t.TempDir()
	writeFixture(t, proc, "cgroup", "5:cpu,cpuacct:/docker/job\n6:memory:/docker/job\n")
	writeFixture(t, proc, "mountinfo", mountLine("/docker", cpuMount, "cgroup", "rw,cpu,cpuacct")+mountLine("/docker", memoryMount, "cgroup", "rw,memory"))
	writeFixture(t, cpuMount, "job/cpuacct.usage", "4500000000\n")
	writeFixture(t, memoryMount, "job/memory.usage_in_bytes", "512\n")
	cpu, cpuOK, memory, memoryOK := readCgroupUsage(proc)
	if !cpuOK || cpu != 4.5 || !memoryOK || memory != 512 {
		t.Fatalf("cpu=%v (%v), memory=%v (%v)", cpu, cpuOK, memory, memoryOK)
	}
	if err := os.Remove(filepath.Join(cpuMount, "job", "cpuacct.usage")); err != nil {
		t.Fatal(err)
	}
	_, cpuOK, memory, memoryOK = readCgroupUsage(proc)
	if cpuOK || !memoryOK || memory != 512 {
		t.Fatal("a missing controller reading must not hide the other metric")
	}
}

func TestCgroupMountMismatchDoesNotFallBackToRoot(t *testing.T) {
	proc, mount := t.TempDir(), t.TempDir()
	writeFixture(t, proc, "cgroup", "0::/other/container\n")
	writeFixture(t, proc, "mountinfo", mountLine("/kubepods", mount, "cgroup2", "rw"))
	writeFixture(t, mount, "cpu.stat", "usage_usec 1000000\n")
	writeFixture(t, mount, "memory.current", "2048\n")
	_, cpuOK, _, memoryOK := readCgroupUsage(proc)
	if cpuOK || memoryOK {
		t.Fatal("must not read an unrelated mount")
	}
}

func TestCgroupOutsideNamespaceIsNotExported(t *testing.T) {
	proc, mount := t.TempDir(), t.TempDir()
	writeFixture(t, proc, "cgroup", "0::/../../host\n")
	writeFixture(t, proc, "mountinfo", mountLine("/", mount, "cgroup2", "rw"))
	writeFixture(t, mount, "host/cpu.stat", "usage_usec 1000000\n")
	writeFixture(t, mount, "host/memory.current", "2048\n")
	registry := prom.NewRegistry()
	if err := registry.Register(cgroupCollectorForProc(proc)); err != nil {
		t.Fatal(err)
	}
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	availability := findMetricFamily(t, families, "vms_convert_cgroup_resource_available")
	if len(availability.Metric) != 2 {
		t.Fatalf("availability=%v", availability.Metric)
	}
	for _, metric := range availability.Metric {
		if metric.GetGauge().GetValue() != 0 {
			t.Fatalf("unexpected availability: %v", metric)
		}
	}
	for _, family := range families {
		if family.GetName() == "vms_convert_cgroup_cpu_usage_seconds_total" || family.GetName() == "vms_convert_cgroup_memory_usage_bytes" {
			t.Fatalf("unexpected host metric %s", family.GetName())
		}
	}
}

func writeFixture(t *testing.T, dir, name, data string) {
	t.Helper()
	file := filepath.Join(dir, filepath.FromSlash(name))
	if err := os.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
}

func mountLine(root, dir, filesystem, options string) string {
	escaped := strings.ReplaceAll(filepath.ToSlash(dir), " ", `\040`)
	return "42 21 0:30 " + root + " " + escaped + " rw - " + filesystem + " cgroup " + options + "\n"
}
