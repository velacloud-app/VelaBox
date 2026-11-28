package updater

import (
	"os"
	"runtime"
	"strings"
)

// CurrentPlatform returns the canonical platform key ("<goos>-<goarch>", e.g. "linux-amd64").
func CurrentPlatform() string {
	return runtime.GOOS + "-" + runtime.GOARCH
}

// DetectRunningInDocker heuristically detects whether the process is running inside a Docker/OCI container.
func DetectRunningInDocker() bool {
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	if _, err := os.Stat("/run/.containerenv"); err == nil {
		return true
	}
	if strings.TrimSpace(os.Getenv("container")) != "" || strings.TrimSpace(os.Getenv("KUBERNETES_SERVICE_HOST")) != "" {
		return true
	}
	if data, err := os.ReadFile("/proc/1/cgroup"); err == nil {
		lower := strings.ToLower(string(data))
		for _, marker := range []string{"docker", "containerd", "kubepods", "podman", "lxc"} {
			if strings.Contains(lower, marker) {
				return true
			}
		}
	}
	return false
}
