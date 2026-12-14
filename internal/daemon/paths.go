package daemon

import (
	"fmt"
	"os"
	"path/filepath"
)

// DefaultSocketPath returns the Unix domain socket path for agentbus.
func DefaultSocketPath() string {
	if p := os.Getenv("AGENTBUS_SOCKET"); p != "" {
		return p
	}
	if dir := os.Getenv("XDG_RUNTIME_DIR"); dir != "" {
		return filepath.Join(dir, "agentbus", "bus.sock")
	}
	return filepath.Join(os.TempDir(), fmt.Sprintf("agentbus-%d", os.Getuid()), "bus.sock")
}

// DefaultStateDir returns the persistent state directory for agentbus.
func DefaultStateDir() string {
	if p := os.Getenv("AGENTBUS_STATE_DIR"); p != "" {
		return p
	}
	if dir := os.Getenv("XDG_STATE_HOME"); dir != "" {
		return filepath.Join(dir, "agentbus")
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(os.TempDir(), fmt.Sprintf("agentbus-state-%d", os.Getuid()))
	}
	return filepath.Join(home, ".local", "state", "agentbus")
}
