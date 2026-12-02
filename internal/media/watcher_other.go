//go:build !linux

package media

import "context"

func (s *Service) startFSWatcher(_ context.Context) {
	// Non-Linux platforms rely on the 2-minute fast disk reconciler and on-access self-healing.
}
