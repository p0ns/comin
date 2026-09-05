package deployer

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestAlreadyDeployedForce(t *testing.T) {
	for _, queued := range []bool{false, true} {
		t.Run(map[bool]string{false: "completed", true: "queued"}[queued], func(t *testing.T) {
			h := newDeployHarness(t, completed("A", "path-a", "switch"))
			if queued {
				h.d.Submit(generation("B", "path-a"), "switch", true)
				b := h.started(t, "path-a", "switch")
				h.d.Submit(generation("C", "path-a"), "switch", true)
				b.result <- nil
				h.finished(t, "B", "switch", "done")
			} else {
				h.d.Submit(generation("C", "path-a"), "switch", true)
			}
			c := h.started(t, "path-a", "switch")
			c.result <- nil
			h.finished(t, "C", "switch", "done")
			h.idle(t)
		})
	}
}

func TestAlreadyDeployedForceReplacement(t *testing.T) {
	for _, force := range []bool{false, true} {
		t.Run(map[bool]string{false: "clear force", true: "set force"}[force], func(t *testing.T) {
			h := newDeployHarness(t, completed("A", "path-a", "switch"))
			h.d.Suspend("test force replacement")
			h.d.Submit(generation("B", "path-b"), "switch", !force)
			require.Eventually(t, h.d.RunnerIsSuspended, 5*time.Second, time.Millisecond)
			h.d.Submit(generation("C", "path-a"), "switch", force)
			h.d.Resume()
			if force {
				c := h.started(t, "path-a", "switch")
				c.result <- nil
				h.finished(t, "C", "switch", "done")
			}
			h.idle(t)
			if !force {
				require.Equal(t, "A", h.d.Deployment().Generation.Uuid)
			}
			// Force is attached to one submission, not to later work.
			h.d.Submit(generation("D", "path-a"), "switch", false)
			h.idle(t)
		})
	}
}

func writeInhibitors(t *testing.T, dir, value string) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "switch-inhibitors"), []byte(`{"test-key":"`+value+`"}`), 0600))
}

func TestAlreadyDeployedInhibitedOperations(t *testing.T) {
	for _, submitted := range []string{"switch", "test"} {
		t.Run(submitted, func(t *testing.T) {
			current, candidate := t.TempDir(), t.TempDir()
			writeInhibitors(t, current, "old")
			writeInhibitors(t, candidate, "new")
			h := newDeployHarness(t, nil, func() (string, string) { return current, current })
			h.d.Submit(generation("B", candidate), submitted, false)
			computed := "null"
			if submitted == "switch" {
				computed = "boot"
				b := h.started(t, candidate, computed)
				// A switch submitted during the boot must not be skipped after it.
				h.d.Submit(generation("C", candidate), submitted, false)
				writeInhibitors(t, current, "new")
				b.result <- nil
			}
			b := h.finished(t, "B", computed, "done")
			require.Equal(t, submitted, b.OperationSubmitted)
			require.NotEmpty(t, b.OperationReason)
			require.Equal(t, "old", b.CurrentInhibitors["test-key"])
			require.Equal(t, "new", b.NewInhibitors["test-key"])
			if submitted == "test" {
				h.idle(t) // A null operation must not call the activation function.
				require.False(t, h.d.IsAlreadyDeployed(generation("C", candidate), submitted))
				writeInhibitors(t, current, "new")
				h.d.Submit(generation("C", candidate), submitted, false)
			}
			c := h.started(t, candidate, submitted)
			c.result <- nil
			latest := h.finished(t, "C", submitted, "done")
			require.Empty(t, latest.OperationReason)
			h.d.Submit(generation("D", candidate), submitted, false)
			h.idle(t)
		})
	}
}

func TestAlreadyDeployedInhibitorsChangedWhileQueued(t *testing.T) {
	for _, submitted := range []string{"switch", "test"} {
		t.Run(submitted, func(t *testing.T) {
			current, candidate := t.TempDir(), t.TempDir()
			writeInhibitors(t, current, "same")
			writeInhibitors(t, candidate, "same")
			h := newDeployHarness(t, nil, func() (string, string) { return current, current })
			h.d.Submit(generation("B", candidate), submitted, false)
			b := h.started(t, candidate, submitted)
			h.d.Submit(generation("C", candidate), submitted, false)
			// The completed operation matches, but its inhibitor context no longer does.
			writeInhibitors(t, current, "changed")
			b.result <- nil
			h.finished(t, "B", submitted, "done")
			computed := "null"
			if submitted == "switch" {
				computed = "boot"
				c := h.started(t, candidate, computed)
				c.result <- nil
			}
			c := h.finished(t, "C", computed, "done")
			require.Equal(t, submitted, c.OperationSubmitted)
			require.NotEmpty(t, c.OperationReason)
			h.idle(t)
		})
	}
}

func TestAlreadyDeployedForceStillUsesInhibitors(t *testing.T) {
	for _, submitted := range []string{"switch", "test"} {
		t.Run(submitted, func(t *testing.T) {
			current, candidate := t.TempDir(), t.TempDir()
			writeInhibitors(t, current, "old")
			writeInhibitors(t, candidate, "new")
			h := newDeployHarness(t, completed("A", candidate, submitted), func() (string, string) { return current, current })
			h.d.Submit(generation("B", candidate), submitted, true)
			computed := "null"
			if submitted == "switch" {
				computed = "boot"
				b := h.started(t, candidate, computed)
				b.result <- nil
			}
			b := h.finished(t, "B", computed, "done")
			require.Equal(t, submitted, b.OperationSubmitted)
			h.idle(t)
		})
	}
}

func TestAlreadyDeployedInhibitorsChangedAfterCompletion(t *testing.T) {
	current, candidate := t.TempDir(), t.TempDir()
	writeInhibitors(t, current, "old")
	writeInhibitors(t, candidate, "new")
	h := newDeployHarness(t, completed("A", candidate, "switch"), func() (string, string) { return current, current })
	require.False(t, h.d.IsAlreadyDeployed(generation("B", candidate), "switch"))
	h.d.Submit(generation("B", candidate), "switch", false)
	b := h.started(t, candidate, "boot")
	b.result <- nil
	h.finished(t, "B", "boot", "done")
	h.idle(t)
}
