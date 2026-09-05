package deployer

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/dustin/go-humanize"
	"github.com/nlewo/comin/internal/store"
	"github.com/nlewo/comin/internal/types"
	"github.com/nlewo/comin/internal/utils"
	"github.com/nlewo/comin/pkg/protobuf"
	"github.com/sirupsen/logrus"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

const (
	ReasonDeploymentBuilder = "builder"
	ReasonDeploymentManual  = "manual"
)

type DeployFunc func(context.Context, string, string, []string) (bool, string, error)

type Deployer struct {
	GenerationCh       chan *protobuf.Generation
	deployerFunc       DeployFunc
	DeploymentDoneCh   chan *protobuf.Deployment
	mu                 sync.Mutex
	deployment         atomic.Pointer[protobuf.Deployment]
	previousDeployment atomic.Pointer[protobuf.Deployment]
	isDeploying        atomic.Bool
	// The next generation to deploy. nil when there is no new generation to deploy
	GenerationToDeploy *protobuf.Generation
	// The operation to use for the next deployment
	Operation string
	force     bool
	// Reason is the reason of the next deployment
	Reason                string
	generationAvailableCh chan struct{}
	postDeploymentCommand string
	getStorepaths         func() (booted, current string)

	isSuspended atomic.Bool
	resumeCh    chan struct{}
	// This is true when the runner is actually suspended. This is
	// mainly used for testing purpose.
	runnerIsSuspended atomic.Bool
	store             *store.Store
}

func (d *Deployer) State() *protobuf.Deployer {
	d.mu.Lock()
	defer d.mu.Unlock()
	return &protobuf.Deployer{
		IsDeploying:        wrapperspb.Bool(d.isDeploying.Load()),
		GenerationToDeploy: d.GenerationToDeploy,
		Operation:          d.Operation,
		Deployment:         d.deployment.Load(),
		PreviousDeployment: d.previousDeployment.Load(),
		IsSuspended:        wrapperspb.Bool(d.isSuspended.Load()),
	}
}

func (d *Deployer) Deployment() *protobuf.Deployment {
	return d.deployment.Load()
}

func (d *Deployer) IsDeploying() bool {
	return d.isDeploying.Load()
}

func (d *Deployer) RunnerIsSuspended() bool {
	return d.runnerIsSuspended.Load()
}

func (d *Deployer) IsSuspended() bool {
	return d.isSuspended.Load()
}

func showDeployment(padding string, d *protobuf.Deployment) {
	switch d.Status {
	case store.StatusToString(store.Running):
		fmt.Printf("%sDeployment is running since %s\n", padding, humanize.Time(d.StartedAt.AsTime()))
		fmt.Printf("%sOperation %s\n", padding, d.Operation)
	case store.StatusToString(store.Done):
		fmt.Printf("%sDeployment succeeded %s\n", padding, humanize.Time(d.EndedAt.AsTime()))
		fmt.Printf("%sOperation %s\n", padding, d.Operation)
		fmt.Printf("%sProfilePath %s\n", padding, d.ProfilePath)
	case store.StatusToString(store.Failed):
		fmt.Printf("%sDeployment failed %s\n", padding, humanize.Time(d.EndedAt.AsTime()))
		fmt.Printf("%sOperation %s\n", padding, d.Operation)
		fmt.Printf("%sProfilePath %s\n", padding, d.ProfilePath)
	}
	fmt.Printf("%sGeneration %s\n", padding, d.Generation.Uuid)
	fmt.Printf("%sCommit ID %s from %s/%s\n", padding, d.Generation.SelectedCommitId, d.Generation.SelectedRemoteName, d.Generation.SelectedBranchName)
	fmt.Printf("%sCommit message %s\n", padding, strings.Trim(d.Generation.SelectedCommitMsg, "\n"))
	fmt.Printf("%sOutpath %s\n", padding, d.Generation.OutPath)
}

func Show(s *protobuf.Deployer, padding string) {
	fmt.Printf("  Deployer\n")
	if s.Deployment == nil {
		if s.PreviousDeployment == nil {
			fmt.Printf("%sNo deployment yet\n", padding)
			return
		}
		showDeployment(padding, s.PreviousDeployment)
		return
	}
	showDeployment(padding, s.Deployment)
}

func New(store *store.Store, deployFunc DeployFunc, previousDeployment *protobuf.Deployment, postDeploymentCommand string) *Deployer {
	if previousDeployment != nil {
		logrus.Infof("deployer: initializing with previous deployment %s", previousDeployment.Uuid)
	}
	deployer := &Deployer{
		store:                 store,
		DeploymentDoneCh:      make(chan *protobuf.Deployment, 1),
		deployerFunc:          deployFunc,
		generationAvailableCh: make(chan struct{}, 1),
		postDeploymentCommand: postDeploymentCommand,
		getStorepaths:         utils.GetBootedAndCurrentStorepaths,

		resumeCh: make(chan struct{}, 1),
	}
	if previousDeployment != nil {
		previousDeployment = proto.Clone(previousDeployment).(*protobuf.Deployment)
	}
	deployer.previousDeployment.Store(previousDeployment)
	deployer.deployment.Store(previousDeployment)

	dState := store.GetState().Deployer
	isSuspended := dState.IsSuspended
	if isSuspended {
		logrus.Infof("deployer: suspended because of %s", dState.SuspendReason)
		deployer.isSuspended.Store(true)
	}

	return deployer
}

func (d *Deployer) Suspend(reason string) {
	d.isSuspended.Store(true)
	d.store.DeployerUpdate(&protobuf.DeployerState{
		IsSuspended:   true,
		SuspendReason: reason,
	})
}

func (d *Deployer) Resume() {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.isSuspended.Store(false)
	d.store.DeployerUpdate(&protobuf.DeployerState{
		IsSuspended:   false,
		SuspendReason: "",
	})
	select {
	case d.resumeCh <- struct{}{}:
	default:
	}
}

func (d *Deployer) IsAlreadyDeployed(generation *protobuf.Generation, operation string) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	// A pending generation can change the system before this candidate runs.
	return d.GenerationToDeploy == nil && d.isAlreadyDeployed(generation, operation)
}

// isAlreadyDeployed requires mu. Only the latest completed deployment is
// evidence: a running or failed activation may have changed the system.
func (d *Deployer) isAlreadyDeployed(generation *protobuf.Generation, operation string) bool {
	latest := d.deployment.Load()
	if d.isDeploying.Load() || generation == nil || generation.OutPath == "" ||
		latest == nil || latest.Generation == nil || latest.Status != store.StatusToString(store.Done) ||
		latest.EndedAt == nil || latest.ErrorMsg != "" {
		return false
	}
	// Compare the requested operation with what actually completed, not with
	// OperationSubmitted: an inhibited boot/null is not a switch/test.
	if generation.OutPath != latest.Generation.OutPath || latest.Operation != operation {
		return false
	}
	_, current := d.getStorepaths()
	if store.DeploymentOperation(operation, current, generation.OutPath) != operation {
		return false
	}
	logrus.Infof("deployer: skipping deployment of generation %s: out path %s with operation %s has already been deployed", generation.Uuid, generation.OutPath, operation)
	return true
}

// Submit submits a generation to be deployed. If a deployment is
// running, this generation will be deployed once the current
// deployment is finished. If this generation is the same than the one
// of the last deployment, this generation is skipped.
func (d *Deployer) Submit(generation *protobuf.Generation, operation string, force bool) {
	if generation == nil {
		return
	}
	logrus.Infof("deployer: submitting generation %s with operation %s (force: %t)", generation.Uuid, operation, force)
	d.mu.Lock()
	defer d.mu.Unlock()

	if force || d.GenerationToDeploy != nil || !d.isAlreadyDeployed(generation, operation) {
		d.GenerationToDeploy = proto.Clone(generation).(*protobuf.Generation)
		d.Operation = operation
		d.force = force
		select {
		case d.generationAvailableCh <- struct{}{}:
		default:
		}
	}
}

func (d *Deployer) Run(ctx context.Context) {
	go func() {
		for {
			var cominNeedRestart bool
			var profilePath string
			var err error
			select {
			case <-ctx.Done():
				return
			case <-d.generationAvailableCh:
			}

			if d.isSuspended.Load() {
				d.runnerIsSuspended.Store(true)
				select {
				case <-ctx.Done():
					return
				case <-d.resumeCh:
				}
				d.runnerIsSuspended.Store(false)
			}

			d.mu.Lock()
			g, operationSubmitted, reason, force := d.GenerationToDeploy, d.Operation, d.Reason, d.force
			d.GenerationToDeploy = nil
			d.force = false
			// Notices are coalesced, and a newer submission can replace the queue.
			// Recheck after the preceding deployment, but preserve forced requests.
			if g == nil || (!force && d.isAlreadyDeployed(g, operationSubmitted)) {
				d.mu.Unlock()
				continue
			}
			d.isDeploying.Store(true)
			d.mu.Unlock()
			logrus.Infof("deployer: deploying generation %s with the submitted operation %s", g.Uuid, operationSubmitted)
			booted, current := d.getStorepaths()
			dpl := d.store.NewDeployment(g, operationSubmitted, reason, booted, current)
			operationComputed := dpl.Operation
			d.mu.Lock()
			d.previousDeployment.Store(d.Deployment())
			// The store mutates its records. Publish separate, immutable snapshots.
			d.deployment.Store(proto.Clone(dpl).(*protobuf.Deployment))
			d.mu.Unlock()
			if err := d.store.DeploymentStarted(dpl.Uuid, booted, current); err != nil {
				logrus.Errorf("deployer: could not update the deployment %s in the store", dpl.Uuid)
				d.isDeploying.Store(false)
				continue
			}
			d.deployment.Store(proto.Clone(dpl).(*protobuf.Deployment))
			if operationComputed != types.OperationNull {
				profilePaths := d.store.GetDeploymentProfilePaths()
				cominNeedRestart, profilePath, err = d.deployerFunc(
					ctx,
					g.OutPath,
					operationComputed,
					profilePaths,
				)
			}
			if err := d.store.DeploymentFinished(dpl.Uuid, err, cominNeedRestart, profilePath, booted, current); err != nil {
				logrus.Errorf("deployer: could not update the deployment %s in the store", dpl.Uuid)
				d.isDeploying.Store(false)
				continue
			}
			deployment := proto.Clone(dpl).(*protobuf.Deployment)
			cmd := d.postDeploymentCommand
			if cmd != "" {
				_, err = runPostDeploymentCommand(cmd, deployment)
				if err != nil {
					logrus.Errorf("deployer: deploying generation %s, post deployment command [%s] failed %v", g.Uuid, cmd, err)
				}
			}

			d.mu.Lock()
			d.deployment.Store(deployment)
			d.isDeploying.Store(false)
			d.mu.Unlock()
			select {
			case <-ctx.Done():
				return
			case d.DeploymentDoneCh <- deployment:
			}
		}
	}()
}
