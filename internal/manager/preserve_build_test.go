package manager

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/builder"
	"github.com/nlewo/comin/internal/deployer"
	"github.com/nlewo/comin/internal/fetcher"
	"github.com/nlewo/comin/internal/prometheus"
	"github.com/nlewo/comin/internal/scheduler"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/internal/utils"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/stretchr/testify/require"
)

type sameDrvExecutorMock struct {
	mu           sync.Mutex
	storePaths   map[string]bool
	evalCh       chan chan struct{}
	buildCh      chan chan error
	buildStarted atomic.Int32
	buildCancel  atomic.Int32
}

func newSameDrvExecutorMock() *sameDrvExecutorMock {
	return &sameDrvExecutorMock{
		storePaths: make(map[string]bool),
		evalCh:     make(chan chan struct{}, 8),
		buildCh:    make(chan chan error, 8),
	}
}

func (m *sameDrvExecutorMock) ReadMachineId() (string, error) { return "", nil }
func (m *sameDrvExecutorMock) NeedToReboot(_, _ string) bool  { return false }
func (m *sameDrvExecutorMock) IsStorePathExist(outPath string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.storePaths[outPath]
}
func (m *sameDrvExecutorMock) Deploy(ctx context.Context, outPath, operation string, profilePaths []string) (bool, string, error) {
	return false, "profile-path", nil
}
func (m *sameDrvExecutorMock) Eval(ctx context.Context, repositoryPath, repositorySubdir, commitId, systemAttr, hostname string, submodules bool) (string, string, string, error) {
	release := make(chan struct{}, 1)
	m.evalCh <- release
	select {
	case <-ctx.Done():
		return "", "", "", ctx.Err()
	case <-release:
		return "/nix/store/same.drv", "/nix/store/same-out", "", nil
	}
}
func (m *sameDrvExecutorMock) Build(ctx context.Context, drvPath string) error {
	m.buildStarted.Add(1)
	release := make(chan error, 1)
	m.buildCh <- release
	select {
	case <-ctx.Done():
		m.buildCancel.Add(1)
		return ctx.Err()
	case err := <-release:
		if err == nil {
			m.mu.Lock()
			m.storePaths["/nix/store/same-out"] = true
			m.mu.Unlock()
		}
		return err
	}
}

func TestManagerPreservesBuildOnSameDrvCommit(t *testing.T) {
	r := utils.NewRepositoryMock()
	tmp := t.TempDir()
	bk := broker.New()
	bk.Start()
	t.Cleanup(bk.Stop)

	ctx := t.Context()
	f := fetcher.NewFetcher(r, bk)
	f.Start(ctx)
	s, err := store.New(bk, tmp+"/state.json", tmp+"/gcroots", 1, 1, 1)
	require.NoError(t, err)

	eMock := newSameDrvExecutorMock()
	b := builder.New(s, eMock, "repoPath", "", "", "my-machine", false, 5*time.Second, 5*time.Second)

	var deployCount atomic.Int32
	deployFunc := func(context.Context, string, string, []string) (bool, string, error) {
		deployCount.Add(1)
		return false, "profile-path", nil
	}
	d := deployer.New(s, deployFunc, nil, "")
	bc := NewConfirmer(bk, Without, 0, "")
	bc.Start()
	dc := NewConfirmer(bk, Without, 0, "")
	dc.Start()
	ops := ConfigurationOperations{"origin": {"main": "switch"}}
	m := New(s, prometheus.New(), scheduler.New(), f, b, d, "", "my-machine", eMock, bc, dc, bk, ops)
	go m.Run(ctx)

	// Commit 1 triggers eval and build.
	f.TriggerFetch([]string{"origin"})
	r.RsCh <- &protobuf.RepositoryStatus{
		SelectedRemoteName: "origin",
		SelectedBranchName: "main",
		SelectedCommitId:   "commit-1",
	}
	(<-eMock.evalCh) <- struct{}{}
	buildRelease := <-eMock.buildCh

	// Commit 2 arrives while commit-1 is building and evaluates to the same drvPath.
	f.TriggerFetch([]string{"origin"})
	r.RsCh <- &protobuf.RepositoryStatus{
		SelectedRemoteName: "origin",
		SelectedBranchName: "main",
		SelectedCommitId:   "commit-2",
	}
	(<-eMock.evalCh) <- struct{}{}

	require.Eventually(t, func() bool {
		st := m.GetState().Builder
		return !st.IsEvaluating.GetValue() && st.IsBuilding.GetValue() &&
			st.Generation != nil && st.Generation.SelectedCommitId == "commit-2"
	}, 3*time.Second, 20*time.Millisecond)

	// Finish the single active build; deployer deploys commit-2 once.
	buildRelease <- nil
	require.Eventually(t, func() bool {
		dpl := m.GetState().Deployer.Deployment
		return dpl != nil && dpl.Status == store.StatusToString(store.Done) &&
			dpl.Generation.SelectedCommitId == "commit-2"
	}, 3*time.Second, 20*time.Millisecond)

	require.Equal(t, int32(1), eMock.buildStarted.Load())
	require.Equal(t, int32(0), eMock.buildCancel.Load())
	require.Equal(t, int32(1), deployCount.Load())
}
