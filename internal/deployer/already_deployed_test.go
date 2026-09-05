package deployer

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func generation(id, path string) *protobuf.Generation {
	return &protobuf.Generation{Uuid: id, SelectedCommitId: id, OutPath: path}
}

func completed(id, path, operation string) *protobuf.Deployment {
	return &protobuf.Deployment{
		Uuid: id, Generation: generation(id, path), Operation: operation,
		Status: "done", EndedAt: timestamppb.Now(),
	}
}

func TestIsAlreadyDeployedEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*protobuf.Deployment)
		want   bool
	}{
		{"completed restart seed", func(*protobuf.Deployment) {}, true},
		{"failed", func(d *protobuf.Deployment) { d.Status = "failed" }, false},
		{"running", func(d *protobuf.Deployment) { d.Status = "running" }, false},
		{"initial", func(d *protobuf.Deployment) { d.Status = "init" }, false},
		{"missing status", func(d *protobuf.Deployment) { d.Status = "" }, false},
		{"incomplete", func(d *protobuf.Deployment) { d.EndedAt = nil }, false},
		// Before #169, a failed record could have status done and an error.
		{"historical failure", func(d *protobuf.Deployment) { d.ErrorMsg = "failed" }, false},
		{"missing generation", func(d *protobuf.Deployment) { d.Generation = nil }, false},
		{"missing path", func(d *protobuf.Deployment) { d.Generation.OutPath = "" }, false},
		{"different path", func(d *protobuf.Deployment) { d.Generation.OutPath = "other" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			seed := completed("A", "path-a", "switch")
			tc.change(seed)
			d := New(newTestStore(t), nil, seed, "")
			require.Equal(t, tc.want, d.IsAlreadyDeployed(generation("B", "path-a"), "switch"))
			require.False(t, d.IsAlreadyDeployed(nil, "switch"))
			require.False(t, d.IsAlreadyDeployed(generation("B", ""), "switch"))
		})
	}
	d := New(newTestStore(t), nil, nil, "")
	require.False(t, d.IsAlreadyDeployed(generation("A", "path-a"), "switch"))
	d.Submit(nil, "switch", false)
	require.Nil(t, d.State().GenerationToDeploy)
}

func TestIsAlreadyDeployedOperations(t *testing.T) {
	for _, previous := range []string{"switch", "boot", "test", "null"} {
		for _, next := range []string{"switch", "boot", "test", "null"} {
			t.Run(previous+"/"+next, func(t *testing.T) {
				d := New(newTestStore(t), nil, completed("A", "path-a", previous), "")
				require.Equal(t, previous == next, d.IsAlreadyDeployed(generation("B", "path-a"), next))
			})
		}
	}
}

type activation struct {
	path, operation string
	result          chan error
}

type deployHarness struct {
	d     *Deployer
	calls chan activation
}

func newTestStore(t *testing.T) *store.Store {
	t.Helper()
	tmp := t.TempDir()
	bk := broker.New()
	bk.Start()
	t.Cleanup(bk.Stop)
	s, err := store.New(bk, tmp+"/state.json", tmp+"/gcroots", 2, 2, 5)
	require.NoError(t, err)
	return s
}

func newDeployHarness(t *testing.T, seed *protobuf.Deployment, paths ...func() (string, string)) *deployHarness {
	t.Helper()
	s := newTestStore(t)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	h := &deployHarness{calls: make(chan activation, 10)}
	h.d = New(s, func(ctx context.Context, path, operation string, _ []string) (bool, string, error) {
		call := activation{path: path, operation: operation, result: make(chan error, 1)}
		h.calls <- call
		select {
		case err := <-call.result:
			return false, "profile-" + path, err
		case <-ctx.Done():
			return false, "", ctx.Err()
		}
	}, seed, "")
	if len(paths) > 0 {
		h.d.getStorepaths = paths[0]
	}
	h.d.Run(ctx)
	return h
}

func (h *deployHarness) started(t *testing.T, path, operation string) activation {
	t.Helper()
	select {
	case call := <-h.calls:
		require.Equal(t, path, call.path)
		require.Equal(t, operation, call.operation)
		state := h.d.State()
		require.True(t, state.IsDeploying.GetValue())
		require.Equal(t, path, state.Deployment.Generation.OutPath)
		require.Equal(t, operation, state.Deployment.Operation)
		require.Equal(t, "running", state.Deployment.Status)
		return call
	case <-time.After(5 * time.Second):
		t.Fatal("deployment did not start")
		return activation{}
	}
}

func (h *deployHarness) finished(t *testing.T, id, operation, status string) *protobuf.Deployment {
	t.Helper()
	select {
	case d := <-h.d.DeploymentDoneCh:
		require.Equal(t, id, d.Generation.Uuid)
		require.Equal(t, operation, d.Operation)
		require.Equal(t, status, d.Status)
		return d
	case <-time.After(5 * time.Second):
		t.Fatal("deployment did not finish")
		return nil
	}
}

func (h *deployHarness) idle(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool {
		state := h.d.State()
		return state.GenerationToDeploy == nil && !state.IsDeploying.GetValue()
	}, 5*time.Second, time.Millisecond)
	select {
	case call := <-h.calls:
		t.Fatalf("unexpected activation: %s %s", call.path, call.operation)
	default:
	}
}

func TestAlreadyDeployedLatestCompleted(t *testing.T) {
	h := newDeployHarness(t, nil)
	h.d.Submit(generation("A", "path-a"), "switch", false)
	a := h.started(t, "path-a", "switch")
	a.result <- nil
	h.finished(t, "A", "switch", "done")
	h.d.Submit(generation("B", "path-b"), "switch", false)
	b := h.started(t, "path-b", "switch")
	b.result <- nil
	latest := h.finished(t, "B", "switch", "done")
	h.d.Submit(generation("C", "path-b"), "switch", false)
	h.idle(t)
	require.Same(t, latest, h.d.Deployment())
	require.Equal(t, "A", h.d.State().PreviousDeployment.Generation.Uuid)
}

func TestAlreadyDeployedQueued(t *testing.T) {
	for _, tc := range []struct {
		name, path, operation string
		err                   error
		skip                  bool
	}{
		{"same path", "path-b", "switch", nil, true},
		{"different path", "path-c", "switch", nil, false},
		{"old path while running", "path-a", "switch", nil, false},
		{"different operation", "path-b", "boot", nil, false},
		{"failed retry", "path-b", "switch", errors.New("failed switch"), false},
		{"uncertain old system after failure", "path-a", "switch", errors.New("partial switch"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newDeployHarness(t, completed("A", "path-a", "switch"))
			h.d.Submit(generation("B", "path-b"), "switch", false)
			b := h.started(t, "path-b", "switch")
			running := h.d.State().Deployment
			require.False(t, h.d.IsAlreadyDeployed(generation("C", tc.path), tc.operation))
			h.d.Submit(generation("C", tc.path), tc.operation, false)
			b.result <- tc.err
			status := "done"
			if tc.err != nil {
				status = "failed"
			}
			h.finished(t, "B", "switch", status)
			if !tc.skip {
				c := h.started(t, tc.path, tc.operation)
				c.result <- nil
				h.finished(t, "C", tc.operation, "done")
			}
			h.idle(t)
			// A reader can keep a running snapshot while the store finishes it.
			require.Equal(t, "running", running.Status)
			require.Nil(t, running.EndedAt)
		})
	}
}

func TestAlreadyDeployedFailedRetryAfterCompletion(t *testing.T) {
	for _, path := range []string{"path-a", "path-b"} {
		t.Run(path, func(t *testing.T) {
			h := newDeployHarness(t, completed("A", "path-a", "switch"))
			h.d.Submit(generation("B", "path-b"), "switch", false)
			b := h.started(t, "path-b", "switch")
			b.result <- errors.New("partial switch")
			h.finished(t, "B", "switch", "failed")
			require.False(t, h.d.IsAlreadyDeployed(generation("C", path), "switch"))
			h.d.Submit(generation("C", path), "switch", false)
			c := h.started(t, path, "switch")
			c.result <- nil
			h.finished(t, "C", "switch", "done")
			h.idle(t)
		})
	}
}

func TestAlreadyDeployedPendingReplacement(t *testing.T) {
	h := newDeployHarness(t, completed("A", "path-a", "switch"))
	h.d.Suspend("test pending replacement")
	h.d.Submit(generation("B", "path-b"), "switch", false)
	require.Eventually(t, h.d.RunnerIsSuspended, 5*time.Second, time.Millisecond)
	// The newest submission must supersede B, even though A is still active.
	require.False(t, h.d.IsAlreadyDeployed(generation("C", "path-a"), "switch"))
	h.d.Submit(generation("C", "path-a"), "switch", false)
	h.d.Resume()
	h.idle(t)
	require.Equal(t, "A", h.d.Deployment().Generation.Uuid)
	// A replacement may leave an extra notice after the queue is drained.
	// The runner must handle that notice and still accept subsequent work.
	h.d.Submit(generation("D", "path-d"), "test", false)
	d := h.started(t, "path-d", "test")
	d.result <- nil
	h.finished(t, "D", "test", "done")
	h.idle(t)
}

func TestAlreadyDeployedConcurrentReaders(t *testing.T) {
	h := newDeployHarness(t, completed("A", "path-a", "switch"))
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for range 3 {
		readers.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					state := h.d.State()
					_ = state.Deployment.GetStatus()
					_ = state.Deployment.GetEndedAt().GetSeconds()
					_ = h.d.Deployment().GetProfilePath()
					h.d.IsAlreadyDeployed(generation("C", "path-b"), "switch")
				}
			}
		})
	}
	t.Cleanup(func() { close(stop); readers.Wait() })
	h.d.Submit(generation("B", "path-b"), "switch", false)
	b := h.started(t, "path-b", "switch")
	b.result <- nil
	h.finished(t, "B", "switch", "done")
	h.idle(t)
}

func TestAlreadyDeployedManualSwitchSemantics(t *testing.T) {
	// A completed boot/test must still allow a non-forced manual switch.
	for _, operation := range []string{"boot", "test", "null", "switch"} {
		t.Run(operation, func(t *testing.T) {
			h := newDeployHarness(t, completed("A", "path-a", operation))
			h.d.Reason = ReasonDeploymentManual
			h.d.Submit(generation("A", "path-a"), "switch", false)
			if operation != "switch" {
				a := h.started(t, "path-a", "switch")
				a.result <- nil
				d := h.finished(t, "A", "switch", "done")
				require.Equal(t, ReasonDeploymentManual, d.Reason)
			}
			h.idle(t)
		})
	}
}
