package builder

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/require"
)

type evalOutcome struct {
	drvPath   string
	outPath   string
	machineId string
	err       error
}

type evalCall struct {
	commitId string
	release  chan evalOutcome
}

type buildCall struct {
	drvPath string
	release chan error
}

type controlledExecutor struct {
	mu           sync.Mutex
	storePaths   map[string]bool
	evalCalls    chan evalCall
	buildCalls   chan buildCall
	evalStarted  atomic.Int32
	evalCanceled atomic.Int32
	buildStarted atomic.Int32
	buildCancel  atomic.Int32
	drvToOut     map[string]string
}

func newControlledExecutor() *controlledExecutor {
	return &controlledExecutor{
		storePaths: make(map[string]bool),
		evalCalls:  make(chan evalCall, 16),
		buildCalls: make(chan buildCall, 16),
		drvToOut:   make(map[string]string),
	}
}

func (e *controlledExecutor) setStorePath(outPath string, exists bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.storePaths[outPath] = exists
}

func (e *controlledExecutor) registerDrvOut(drvPath, outPath string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.drvToOut[drvPath] = outPath
}

func (e *controlledExecutor) ReadMachineId() (string, error) { return "", nil }
func (e *controlledExecutor) NeedToReboot(_, _ string) bool  { return false }

func (e *controlledExecutor) IsStorePathExist(storePath string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.storePaths[storePath]
}

func (e *controlledExecutor) Deploy(ctx context.Context, outPath, operation string, profilePaths []string) (bool, string, error) {
	return false, "", nil
}

func (e *controlledExecutor) Eval(ctx context.Context, repositoryPath, repositorySubdir, commitId, systemAttr, hostname string, submodules bool) (string, string, string, error) {
	e.evalStarted.Add(1)
	call := evalCall{
		commitId: commitId,
		release:  make(chan evalOutcome, 1),
	}
	e.evalCalls <- call
	select {
	case <-ctx.Done():
		e.evalCanceled.Add(1)
		return "", "", "", ctx.Err()
	case res := <-call.release:
		if res.err == nil && res.drvPath != "" && res.outPath != "" {
			e.registerDrvOut(res.drvPath, res.outPath)
		}
		return res.drvPath, res.outPath, res.machineId, res.err
	}
}

func (e *controlledExecutor) Build(ctx context.Context, drvPath string) error {
	e.buildStarted.Add(1)
	call := buildCall{
		drvPath: drvPath,
		release: make(chan error, 1),
	}
	e.buildCalls <- call
	select {
	case <-ctx.Done():
		e.buildCancel.Add(1)
		return ctx.Err()
	case err := <-call.release:
		if err == nil {
			e.mu.Lock()
			if outPath, ok := e.drvToOut[drvPath]; ok {
				e.storePaths[outPath] = true
			}
			e.mu.Unlock()
		}
		return err
	}
}

func newTestBuilder(t *testing.T, exec *controlledExecutor) (*Builder, *store.Store) {
	t.Helper()
	tmp := t.TempDir()
	bk := broker.New()
	bk.Start()
	t.Cleanup(bk.Stop)

	s, err := store.New(bk, tmp+"/state.json", tmp+"/gcroots", 1, 1, 1)
	require.NoError(t, err)
	b := New(s, exec, "", "", "", "test-host", false, 5*time.Second, 5*time.Second)
	return b, s
}

func recvChan[T any](t *testing.T, ch <-chan T, msg string) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(3 * time.Second):
		require.FailNow(t, "timed out waiting for "+msg)
		var zero T
		return zero
	}
}

func TestEvalSameDrvPreservesActiveBuild(t *testing.T) {
	exec := newControlledExecutor()
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	// Commit 1 evaluates to drv-A and starts building.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	bld1 := recvChan(t, exec.buildCalls, "build 1")
	require.Equal(t, "/nix/store/aaa.drv", bld1.drvPath)
	require.True(t, b.State().IsBuilding.GetValue())

	// Commit 2 arrives while build 1 is running and evaluates to the exact same drvPath.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-2"}))
	ev2 := recvChan(t, exec.evalCalls, "eval 2")
	require.Equal(t, "commit-2", ev2.commitId)
	// Active build must still be running during eval 2.
	require.Equal(t, int32(0), exec.buildCancel.Load())
	require.True(t, b.State().IsBuilding.GetValue())
	require.True(t, b.State().IsEvaluating.GetValue())

	ev2.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}

	// Wait for eval 2 to finish and adopt the active build.
	require.Eventually(t, func() bool {
		st := b.State()
		return !st.IsEvaluating.GetValue() && st.IsBuilding.GetValue() &&
			st.Generation != nil && st.Generation.SelectedCommitId == "commit-2" &&
			st.Generation.BuildStatus == store.Building.String()
	}, 2*time.Second, 20*time.Millisecond)

	// Build 1 was NOT canceled or restarted, and EvaluationDone was not emitted for g2.
	require.Equal(t, int32(0), exec.buildCancel.Load())
	require.Equal(t, int32(1), exec.buildStarted.Load())
	select {
	case unexpected := <-b.EvaluationDone:
		require.Failf(t, "unexpected EvaluationDone", "got %s", unexpected)
	default:
	}

	g2UUID := b.State().GenerationUuid
	require.NotEqual(t, g1UUID, g2UUID)
	g2BeforeDone, err := s.GenerationGet(g2UUID)
	require.NoError(t, err)
	require.NotNil(t, g2BeforeDone.BuildStartedAt)

	// Complete the preserved build 1; it must finish against g2 (commit-2).
	bld1.release <- nil
	doneUUID := recvChan(t, b.BuildDone, "build done")
	require.Equal(t, g2UUID, doneUUID)

	require.Eventually(t, func() bool {
		return !b.State().IsBuilding.GetValue()
	}, 2*time.Second, 20*time.Millisecond)

	g2, err := s.GenerationGet(g2UUID)
	require.NoError(t, err)
	require.Equal(t, "commit-2", g2.SelectedCommitId)
	require.Equal(t, store.Evaluated.String(), g2.EvalStatus)
	require.Equal(t, store.Built.String(), g2.BuildStatus)
	require.Empty(t, g2.BuildErr)
	require.Equal(t, int32(1), exec.buildStarted.Load())
	require.Equal(t, int32(0), exec.buildCancel.Load())
}

func TestEvalDifferentDrvStopsActiveBuildAfterEval(t *testing.T) {
	exec := newControlledExecutor()
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	// Commit 1 evaluates to drv-A and starts building.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	_ = recvChan(t, exec.buildCalls, "build 1")
	require.True(t, b.State().IsBuilding.GetValue())

	// Commit 2 starts evaluating; build 1 must NOT be canceled before eval 2 completes.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-2"}))
	ev2 := recvChan(t, exec.evalCalls, "eval 2")
	require.Equal(t, int32(0), exec.buildCancel.Load())
	require.True(t, b.State().IsBuilding.GetValue())

	// Eval 2 finishes with a DIFFERENT drvPath -> build 1 is canceled only now.
	ev2.release <- evalOutcome{drvPath: "/nix/store/bbb.drv", outPath: "/nix/store/bbb-out"}
	g2UUID := recvChan(t, b.EvaluationDone, "eval 2 done")

	require.Equal(t, int32(1), exec.buildCancel.Load())
	require.False(t, b.State().IsBuilding.GetValue())
	require.False(t, b.State().IsEvaluating.GetValue())

	// Drain any canceled build notification from build 1 before starting build 2.
	select {
	case <-b.BuildDone:
	default:
	}

	// Build 2 builds the new drv-B cleanly.
	b.SubmitBuild(ctx, g2UUID)
	bld2 := recvChan(t, exec.buildCalls, "build 2")
	require.Equal(t, "/nix/store/bbb.drv", bld2.drvPath)
	bld2.release <- nil

	doneUUID := recvChan(t, b.BuildDone, "build 2 done")
	require.Equal(t, g2UUID, doneUUID)
	g2, err := s.GenerationGet(g2UUID)
	require.NoError(t, err)
	require.Equal(t, store.Built.String(), g2.BuildStatus)
	require.Equal(t, "/nix/store/bbb.drv", g2.DrvPath)
	require.Equal(t, int32(2), exec.buildStarted.Load())
}

func TestEvalAlreadyBuiltDifferentDrvStopsObsoleteBuild(t *testing.T) {
	exec := newControlledExecutor()
	exec.setStorePath("/nix/store/existing-out", true)
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	// Commit 1 starts building drv-A.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	_ = recvChan(t, exec.buildCalls, "build 1")

	// Commit 2 reverts to an already-built store path for a different drv.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-revert"}))
	ev2 := recvChan(t, exec.evalCalls, "eval 2")
	ev2.release <- evalOutcome{drvPath: "/nix/store/existing.drv", outPath: "/nix/store/existing-out"}

	// Wait for eval 2 to finish; BuildDone must deliver g2 (replacing stale canceled g1 if unconsumed).
	require.Eventually(t, func() bool {
		return !b.State().IsEvaluating.GetValue() && !b.State().IsBuilding.GetValue()
	}, 2*time.Second, 20*time.Millisecond)

	doneUUID := recvChan(t, b.BuildDone, "build done for already-built commit")
	g2, err := s.GenerationGet(doneUUID)
	require.NoError(t, err)
	require.Equal(t, "commit-revert", g2.SelectedCommitId)
	require.Equal(t, store.Built.String(), g2.BuildStatus)
	require.Equal(t, BuildReasonAlreadyBuilt, g2.BuildReason)
	require.Equal(t, int32(1), exec.buildCancel.Load())
	require.Equal(t, int32(1), exec.buildStarted.Load())
}

func TestEvalFailureStopsObsoleteBuild(t *testing.T) {
	exec := newControlledExecutor()
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	_ = recvChan(t, exec.buildCalls, "build 1")

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-broken"}))
	ev2 := recvChan(t, exec.evalCalls, "eval 2")
	ev2.release <- evalOutcome{err: errors.New("nix eval syntax error")}

	g2UUID := recvChan(t, b.EvaluationDone, "eval 2 failed")
	require.Equal(t, int32(1), exec.buildCancel.Load())
	require.False(t, b.State().IsBuilding.GetValue())
	require.False(t, b.State().IsEvaluating.GetValue())

	g2, err := s.GenerationGet(g2UUID)
	require.NoError(t, err)
	require.Equal(t, store.EvalFailed.String(), g2.EvalStatus)
	require.Contains(t, g2.EvalErr, "nix eval syntax error")
}

func TestBuildCompletesWhileSameDrvEvalInFlight(t *testing.T) {
	exec := newControlledExecutor()
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	// Commit 1 evaluates to drv-A and starts building.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	bld1 := recvChan(t, exec.buildCalls, "build 1")

	// Start eval 2 for commit-2 while build 1 is running.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-2"}))
	ev2 := recvChan(t, exec.evalCalls, "eval 2")

	// Build 1 completes WHILE eval 2 is still in flight (materializing out-A in the store).
	bld1.release <- nil
	done1UUID := recvChan(t, b.BuildDone, "build 1 done")
	require.Equal(t, g1UUID, done1UUID)
	require.Eventually(t, func() bool {
		return !b.State().IsBuilding.GetValue()
	}, 2*time.Second, 20*time.Millisecond)

	// Now eval 2 finishes with the same drv-A / out-A.
	ev2.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}

	// Eval 2 sees out-A already exists in the store and emits BuildDone without rebuilding.
	done2UUID := recvChan(t, b.BuildDone, "eval 2 already built")
	require.NotEqual(t, g1UUID, done2UUID)

	g2, err := s.GenerationGet(done2UUID)
	require.NoError(t, err)
	require.Equal(t, "commit-2", g2.SelectedCommitId)
	require.Equal(t, store.Built.String(), g2.BuildStatus)
	require.Equal(t, BuildReasonAlreadyBuilt, g2.BuildReason)
	require.Equal(t, int32(1), exec.buildStarted.Load())
	require.Equal(t, int32(0), exec.buildCancel.Load())
	select {
	case unexpected := <-b.EvaluationDone:
		require.Failf(t, "unexpected EvaluationDone", "got %s", unexpected)
	default:
	}
}

func TestRepeatedEvalCallsWhileBuildingPreserveActiveBuild(t *testing.T) {
	exec := newControlledExecutor()
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	// Commit 1 starts building drv-A.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	bld1 := recvChan(t, exec.buildCalls, "build 1")

	// Rapidly call Eval() three times while build 1 is active.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-2"}))
	_ = recvChan(t, exec.evalCalls, "eval 2")

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-3"}))
	_ = recvChan(t, exec.evalCalls, "eval 3")

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-4"}))
	ev4 := recvChan(t, exec.evalCalls, "eval 4")

	// Prior evals were stopped, but the active build was never touched.
	require.Equal(t, int32(2), exec.evalCanceled.Load())
	require.Equal(t, int32(0), exec.buildCancel.Load())
	require.True(t, b.State().IsBuilding.GetValue())

	// Eval 4 finishes with the same drv-A and adopts build 1.
	ev4.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	require.Eventually(t, func() bool {
		st := b.State()
		return !st.IsEvaluating.GetValue() && st.IsBuilding.GetValue() &&
			st.Generation != nil && st.Generation.SelectedCommitId == "commit-4" &&
			st.Generation.BuildStatus == store.Building.String()
	}, 2*time.Second, 20*time.Millisecond)

	// Finish build 1 -> finishes commit-4 without restarting.
	bld1.release <- nil
	doneUUID := recvChan(t, b.BuildDone, "build done")
	g4, err := s.GenerationGet(doneUUID)
	require.NoError(t, err)
	require.Equal(t, "commit-4", g4.SelectedCommitId)
	require.Equal(t, store.Built.String(), g4.BuildStatus)
	require.Equal(t, int32(1), exec.buildStarted.Load())
	require.Equal(t, int32(0), exec.buildCancel.Load())
}

func TestStopCleanlyStopsActiveEvalAndBuild(t *testing.T) {
	exec := newControlledExecutor()
	b, _ := newTestBuilder(t, exec)
	ctx := t.Context()

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	_ = recvChan(t, exec.buildCalls, "build 1")

	// Start a second eval so both eval and build are concurrently active.
	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-2"}))
	_ = recvChan(t, exec.evalCalls, "eval 2")
	require.True(t, b.State().IsEvaluating.GetValue())
	require.True(t, b.State().IsBuilding.GetValue())

	b.Stop()

	require.False(t, b.State().IsEvaluating.GetValue())
	require.False(t, b.State().IsBuilding.GetValue())
	require.Equal(t, int32(1), exec.evalCanceled.Load())
	require.Equal(t, int32(1), exec.buildCancel.Load())
}

func TestSuspendCleanlyStopsActiveBuildAndAllowsResume(t *testing.T) {
	exec := newControlledExecutor()
	b, s := newTestBuilder(t, exec)
	ctx := t.Context()

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-1"}))
	ev1 := recvChan(t, exec.evalCalls, "eval 1")
	ev1.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g1UUID := recvChan(t, b.EvaluationDone, "eval 1 done")

	b.SubmitBuild(ctx, g1UUID)
	_ = recvChan(t, exec.buildCalls, "build 1")

	require.NoError(t, b.Eval(ctx, &protobuf.RepositoryStatus{SelectedCommitId: "commit-2"}))
	ev2 := recvChan(t, exec.evalCalls, "eval 2")

	// Suspend stops the active build cleanly while allowing in-flight eval to complete.
	require.NoError(t, b.Suspend())
	require.True(t, b.State().IsSuspended.GetValue())
	require.False(t, b.State().IsBuilding.GetValue())
	require.Equal(t, int32(1), exec.buildCancel.Load())
	canceledUUID := recvChan(t, b.BuildDone, "canceled build 1 done")
	require.Equal(t, g1UUID, canceledUUID)
	g1, err := s.GenerationGet(g1UUID)
	require.NoError(t, err)
	require.Contains(t, g1.BuildErr, "context canceled")

	// Eval 2 finishes; submitting build while suspended must not start a build.
	ev2.release <- evalOutcome{drvPath: "/nix/store/aaa.drv", outPath: "/nix/store/aaa-out"}
	g2UUID := recvChan(t, b.EvaluationDone, "eval 2 done")
	b.SubmitBuild(ctx, g2UUID)
	require.False(t, b.State().IsBuilding.GetValue())
	require.Equal(t, int32(1), exec.buildStarted.Load())

	// Resume starts the deferred build and completes it cleanly.
	require.NoError(t, b.Resume(ctx))
	bld2 := recvChan(t, exec.buildCalls, "resumed build")
	require.Equal(t, "/nix/store/aaa.drv", bld2.drvPath)
	bld2.release <- nil

	doneUUID := recvChan(t, b.BuildDone, "resumed build done")
	require.Equal(t, g2UUID, doneUUID)
	g2, err := s.GenerationGet(g2UUID)
	require.NoError(t, err)
	require.Equal(t, store.Built.String(), g2.BuildStatus)
	require.Equal(t, int32(2), exec.buildStarted.Load())
}
