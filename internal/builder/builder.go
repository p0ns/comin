// This package is used to evaluate and build the Nix expression
// describing a system to be deployed.
//
// It works asynchronously. When a new evaluation is started, it cancels
// any previous evaluation while keeping an active build running until
// evaluation finishes. If the new evaluation yields the same drvPath as
// the active build, the active build is preserved instead of restarted.

// The Builder can only manage a single generation. This generation
// first needs to be evaluated and then built.
package builder

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nlewo/comin/internal/executor"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	BuildReasonAlreadyBuilt = "already built"
	BuildReasonNeedBuild    = "need to be built"
)

type Builder struct {
	store          *store.Store
	executor       executor.Executor
	hostname       string
	repositoryPath string
	repositoryDir  string
	systemAttr     string
	submodules     bool
	evalTimeout    time.Duration
	buildTimeout   time.Duration

	mu           sync.Mutex
	isEvaluating atomic.Bool
	isBuilding   atomic.Bool

	// GenerationUuid is the generation UUID currently managed by
	// the builder. This generation can be evaluating, evaluated,
	// building or built.
	// To access this generation, you need to query the store.
	GenerationUuid string

	// Active build tracking, guarded by mu.
	buildGenerationUuid string
	buildDrvPath        string
	buildOutPath        string

	// EvaluationDone is used to be notified a evaluation is finished. Be careful since only a single goroutine can listen it.
	EvaluationDone chan string
	// BuildDone is used to be notified a build is finished. Be careful since only a single goroutine can listen it.
	BuildDone chan string

	evaluator     *Exec
	evaluatorDone chan struct{}

	buildator     *Exec
	buildatorDone chan struct{}

	isSuspended bool
}

func New(store *store.Store, executor executor.Executor, repositoryPath, repositoryDir, systemAttr, hostname string, submodules bool, evalTimeout time.Duration, buildTimeout time.Duration) *Builder {
	logrus.Infof("builder: initialization with repositoryPath=%s, repositoryDir=%s, systemAttr=%s, hostname=%s, submodules=%v, evalTimeout=%fs, buildTimeout=%fs, )",
		repositoryPath, repositoryDir, systemAttr, hostname, submodules, evalTimeout.Seconds(), buildTimeout.Seconds())
	return &Builder{
		store:          store,
		executor:       executor,
		repositoryPath: repositoryPath,
		repositoryDir:  repositoryDir,
		systemAttr:     systemAttr,
		submodules:     submodules,
		hostname:       hostname,
		evalTimeout:    evalTimeout,
		buildTimeout:   buildTimeout,
		EvaluationDone: make(chan string, 1),
		BuildDone:      make(chan string, 1),
	}
}

func (b *Builder) State() *protobuf.Builder {
	b.mu.Lock()
	defer b.mu.Unlock()
	var generation *protobuf.Generation
	var generationUUID string

	if b.GenerationUuid != "" {
		generationUUID = b.GenerationUuid
		if g, err := b.store.GenerationGet(b.GenerationUuid); err == nil {
			generation = &g
		} else {
			logrus.Errorf("builder: generation %s not found in the store: %s", generationUUID, err)
		}
	}
	return &protobuf.Builder{
		Hostname:       b.hostname,
		IsBuilding:     wrapperspb.Bool(b.isBuilding.Load()),
		IsEvaluating:   wrapperspb.Bool(b.isEvaluating.Load()),
		Generation:     generation,
		GenerationUuid: generationUUID,
		IsSuspended:    wrapperspb.Bool(b.isSuspended),
	}
}

func (b *Builder) IsEvaluating() bool {
	return b.isEvaluating.Load()
}

func sendLatest(ch chan string, uuid string) {
	select {
	case ch <- uuid:
	default:
		select {
		case <-ch:
		default:
		}
		select {
		case ch <- uuid:
		default:
		}
	}
}

func stopExecAndWait(exec *Exec, done chan struct{}) {
	if exec != nil {
		exec.Stop()
	}
	if done != nil {
		<-done
	}
}

func (b *Builder) clearEvalLocked(evalExec *Exec) {
	if b.evaluator == evalExec {
		b.isEvaluating.Store(false)
		b.evaluator = nil
		b.evaluatorDone = nil
	}
}

func (b *Builder) stopEval() {
	b.mu.Lock()
	evalExec := b.evaluator
	evalDone := b.evaluatorDone
	b.mu.Unlock()
	stopExecAndWait(evalExec, evalDone)
}

func (b *Builder) stopBuild() {
	b.mu.Lock()
	buildExec := b.buildator
	buildDone := b.buildatorDone
	b.mu.Unlock()
	stopExecAndWait(buildExec, buildDone)
}

// Stop stops the evaluator and the builder if running and waits until
// they have been actually stopped.
func (b *Builder) Stop() {
	b.stopEval()
	b.stopBuild()
}

type Evaluator struct {
	repositoryPath  string
	repostorySubdir string
	systemAttr      string
	commitId        string
	hostname        string
	submodules      bool

	evalFunc executor.EvalFunc

	drvPath   string
	outPath   string
	machineId string
}

func (r *Evaluator) Run(ctx context.Context) (err error) {
	r.drvPath, r.outPath, r.machineId, err = r.evalFunc(ctx, r.repositoryPath, r.repostorySubdir, r.commitId, r.systemAttr, r.hostname, r.submodules)
	return err
}

type Buildator struct {
	drvPath   string
	buildFunc executor.BuildFunc
}

func (r *Buildator) Run(ctx context.Context) (err error) {
	return r.buildFunc(ctx, r.drvPath)
}

// Eval evaluates a generation. It cancels any running evaluation while
// keeping an active build running until the evaluation finishes.
//
// If the evaluation produces the exact same drvPath as the active build,
// the active build is kept running and associated with the new generation.
// Otherwise, any obsolete active build is stopped before proceeding.
//
// At the end of the evaluation, if the storepath is already in the
// Nix store, it considers the build done and notifies BuildDone instead
// of EvaluationDone.
func (b *Builder) Eval(ctx context.Context, rs *protobuf.RepositoryStatus) error {
	// Preempt only any previous evaluation; preserve an active build
	// until we know whether the new commit evaluates to a different drvPath.
	b.stopEval()

	b.mu.Lock()
	g := b.store.NewGeneration(b.hostname, b.repositoryPath, b.repositoryDir, b.systemAttr, rs)
	if err := b.store.GenerationEvalStarted(g.Uuid); err != nil {
		b.mu.Unlock()
		return err
	}
	b.GenerationUuid = g.Uuid
	b.isEvaluating.Store(true)

	evaluator := &Evaluator{
		hostname:        b.hostname,
		repositoryPath:  g.RepositoryPath,
		repostorySubdir: g.RepositorySubdir,
		systemAttr:      g.SystemAttr,
		submodules:      b.submodules,

		commitId: g.SelectedCommitId,
		evalFunc: b.executor.Eval,
	}
	exec := NewExec(evaluator, b.evalTimeout)
	evalExec := &exec
	evalDone := make(chan struct{})
	b.evaluator = evalExec
	b.evaluatorDone = evalDone
	evalExec.Start(ctx)
	b.mu.Unlock()

	go func() {
		defer close(evalDone)
		evalExec.Wait()
		evalErr := evalExec.getErr()

		b.mu.Lock()
		if err := b.store.GenerationEvalFinished(
			g.Uuid,
			evaluator.drvPath,
			evaluator.outPath,
			evaluator.machineId,
			evalErr,
		); err != nil {
			logrus.Errorf("builder: %s", err)
		}

		// If this evaluation was explicitly stopped (by a newer Eval or Stop),
		// do not disturb an active build or emit stale notifications.
		if evalExec.wasStopped() {
			b.clearEvalLocked(evalExec)
			b.mu.Unlock()
			return
		}

		// If an active build is still running for the exact same drvPath, keep it
		// running and re-associate it with this newest evaluated generation.
		if evalErr == nil && evaluator.drvPath != "" && b.isBuilding.Load() && b.buildDrvPath == evaluator.drvPath {
			logrus.Infof("builder: generation %s evaluated to active build drvPath %s, keeping active build running", g.Uuid, evaluator.drvPath)
			if err := b.store.GenerationBuildStart(g.Uuid, BuildReasonNeedBuild); err != nil {
				logrus.Errorf("builder: %s", err)
			}
			b.buildGenerationUuid = g.Uuid
			b.buildOutPath = evaluator.outPath
			b.clearEvalLocked(evalExec)
			b.mu.Unlock()
			return
		}

		// If the store path already exists (e.g. active build completed mid-eval
		// or commit reverted to an existing store path), stop any obsolete build
		// for a different drvPath and mark this generation built.
		if evalErr == nil && b.executor.IsStorePathExist(evaluator.outPath) {
			if b.isBuilding.Load() {
				buildExec := b.buildator
				buildDone := b.buildatorDone
				b.mu.Unlock()
				stopExecAndWait(buildExec, buildDone)
				b.mu.Lock()
				if evalExec.wasStopped() {
					b.clearEvalLocked(evalExec)
					b.mu.Unlock()
					return
				}
			}
			if err := b.store.GenerationBuildStart(g.Uuid, BuildReasonAlreadyBuilt); err != nil {
				logrus.Errorf("builder: %s", err)
			}
			if err := b.store.GenerationBuildFinished(g.Uuid, nil); err != nil {
				logrus.Errorf("builder: %s", err)
			}
			sendLatest(b.BuildDone, g.Uuid)
			b.clearEvalLocked(evalExec)
			b.mu.Unlock()
			return
		}

		// Evaluation produced a different drvPath or failed evaluation:
		// stop any obsolete running build only now.
		if b.isBuilding.Load() {
			buildExec := b.buildator
			buildDone := b.buildatorDone
			b.mu.Unlock()
			stopExecAndWait(buildExec, buildDone)
			b.mu.Lock()
			if evalExec.wasStopped() {
				b.clearEvalLocked(evalExec)
				b.mu.Unlock()
				return
			}
		}

		sendLatest(b.EvaluationDone, g.Uuid)
		b.clearEvalLocked(evalExec)
		b.mu.Unlock()
	}()
	return nil
}

// Suspend only suspends the build. If an evaluation is running, it won't be stopped.
func (b *Builder) Suspend() error {
	b.mu.Lock()
	if b.isSuspended {
		b.mu.Unlock()
		return fmt.Errorf("the builder is already suspended")
	}
	b.isSuspended = true
	b.mu.Unlock()

	b.stopBuild()
	logrus.Infof("builder: builder is suspended")
	return nil
}

func (b *Builder) Resume(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isSuspended {
		return fmt.Errorf("the builder is not suspended")
	} else {
		b.isSuspended = false
		// When the builder is freshly initialized, no generation exists yet.
		if b.GenerationUuid == "" {
			return nil
		}
		generation, err := b.store.GenerationGet(b.GenerationUuid)
		if err != nil {
			return err
		}
		if store.GenerationHasToBeBuilt(&generation) {
			logrus.Infof("builder: builder is resumed and generation %s has to be built", b.GenerationUuid)
			// TODO: expose the error in the builder state
			if err := b.build(ctx, b.GenerationUuid); err != nil {
				logrus.Error(err)
			}
		} else {
			logrus.Infof("builder: builder is resumed while no generation has to be built")
		}
	}
	return nil
}

// SubmitBuild submits a generation for building. If the builder is
// suspended, the generation is only built once resumed, otherwise, it
// is built immediately.
func (b *Builder) SubmitBuild(ctx context.Context, generationUuid string) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.isSuspended {
		logrus.Infof("builder: build submitted for generation %s while the builder is suspended", generationUuid)
	} else {
		// TODO: expose the error in the builder state
		if err := b.build(ctx, generationUuid); err != nil {
			logrus.Error(err)
		}
	}
}

// build builds a generation which has been previously evaluated. This is not thread safe.
func (b *Builder) build(ctx context.Context, generationUuid string) error {
	logrus.Infof("builder: build of generation %s is starting", generationUuid)
	if b.GenerationUuid != "" && generationUuid != b.GenerationUuid {
		return fmt.Errorf("another generation is evaluating or evaluated")
	}

	generation, err := b.store.GenerationGet(generationUuid)
	if err != nil {
		return err
	}
	if generation.EvalStatus != store.Evaluated.String() {
		return fmt.Errorf("the generation is not evaluated")
	}
	if b.isBuilding.Load() {
		return fmt.Errorf("the builder is already building")
	}
	if generation.BuildStatus == store.Built.String() {
		return fmt.Errorf("the generation is already built")
	}

	if err := b.store.GenerationBuildStart(generationUuid, BuildReasonNeedBuild); err != nil {
		return err
	}
	b.isBuilding.Store(true)
	b.buildGenerationUuid = generationUuid
	b.buildDrvPath = generation.DrvPath
	b.buildOutPath = generation.OutPath
	buildator := &Buildator{
		drvPath:   generation.DrvPath,
		buildFunc: b.executor.Build,
	}
	exec := NewExec(buildator, b.buildTimeout)
	buildExec := &exec
	buildDone := make(chan struct{})
	b.buildator = buildExec
	b.buildatorDone = buildDone
	buildExec.Start(ctx)

	go func() {
		defer close(buildDone)
		buildExec.Wait()
		buildErr := buildExec.getErr()

		b.mu.Lock()
		targetUuid := b.buildGenerationUuid
		if targetUuid == "" {
			targetUuid = generationUuid
		}
		if b.buildator == buildExec {
			b.isBuilding.Store(false)
			b.buildGenerationUuid = ""
			b.buildDrvPath = ""
			b.buildOutPath = ""
			b.buildator = nil
			b.buildatorDone = nil
		}
		if err := b.store.GenerationBuildFinished(targetUuid, buildErr); err != nil {
			logrus.Error(err)
		}
		sendLatest(b.BuildDone, targetUuid)
		b.mu.Unlock()
	}()
	return nil
}
