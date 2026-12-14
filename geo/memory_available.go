// Copyright The Prometheus Authors
// SPDX-License-Identifier: Apache-2.0

package geo

import (
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Capacity is a ceiling, not necessarily what a new process can use.
// Sample once at open. A valid zero is different from an unavailable
// measurement: never fall back to total memory on an exhausted host.
func (h *hostLimits) constrainAvailable(n uint64, source string) {
	if n > math.MaxInt || h.memory != 0 && n >= uint64(h.memory) {
		return
	}
	if h.source == "" || int(n) < h.available {
		h.available, h.source = int(n), source
	}
}

func (h *hostLimits) detectAvailable(proc, root string) {
	if kib, ok := memoryStat(filepath.Join(proc, "meminfo"), "MemAvailable:", "kB"); ok && kib <= math.MaxInt/1024 {
		h.constrainAvailable(kib*1024, "memavailable")
	}
	// On Linux with a unified hierarchy, a tighter limit can be inherited
	// or siblings can have consumed part of an ancestor's allocation.
	// Otherwise retain the portable host and cgroup capacity checks.
	data, err := os.ReadFile(filepath.Join(proc, "self", "cgroup"))
	if err != nil {
		return
	}
	for line := range strings.Lines(string(data)) {
		group, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "0::/")
		if !ok {
			continue
		}
		if group == "" {
			group = "."
		}
		if !filepath.IsLocal(group) {
			return
		}
		for dir := filepath.Join(root, group); ; dir = filepath.Dir(dir) {
			h.checkGroup(dir)
			if dir == root || dir == filepath.Dir(dir) {
				return
			}
		}
	}
}

func (h *hostLimits) checkGroup(dir string) {
	limit, ok := memoryValue(filepath.Join(dir, "memory.max"))
	if !ok { // Including an unlimited "max".
		return
	}
	h.memory = effectiveMemory(uint64(h.memory), limit)
	used, ok := memoryValue(filepath.Join(dir, "memory.current"))
	if !ok {
		return
	}
	// A restart may inherit a large page cache. Treat only inactive
	// file pages as reclaimable. Bound the estimate even if the two
	// samples were taken on opposite sides of a large release.
	if inactive, found := memoryStat(filepath.Join(dir, "memory.stat"), "inactive_file", ""); found && inactive <= used {
		used -= inactive
	}
	h.constrainAvailable(limit-min(used, limit), "cgroup-v2")
}

func memoryValue(path string) (uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	n, err := strconv.ParseUint(strings.TrimSpace(string(data)), 10, 64)
	return n, err == nil
}

func memoryStat(path, key, unit string) (uint64, bool) {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0, false
	}
	for line := range strings.Lines(string(data)) {
		if !strings.HasPrefix(line, key) {
			continue
		}
		f := strings.Fields(line)
		if len(f) < 2 || f[0] != key || unit != "" && (len(f) != 3 || f[2] != unit) {
			continue
		}
		n, err := strconv.ParseUint(f[1], 10, 64)
		return n, err == nil
	}
	return 0, false
}
