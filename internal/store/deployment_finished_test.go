package store

import (
	"errors"
	"testing"

	"github.com/nlewo/comin/internal/broker"
	"github.com/nlewo/comin/internal/protobuf"
	"github.com/stretchr/testify/require"
)

func TestDeploymentFinishedStatus(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status Status
	}{
		{"success", nil, Done},
		{"failure", errors.New("activation failed"), Failed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmp := t.TempDir()
			bk := broker.New()
			bk.Start()
			defer bk.Stop()
			s, err := New(bk, tmp+"/state.json", tmp+"/gcroots", 2, 2, 5)
			require.NoError(t, err)
			d := s.NewDeployment(&protobuf.Generation{OutPath: "/nix/store/system"}, "switch", "builder", "", "")
			require.NoError(t, s.DeploymentStarted(d.Uuid, "", ""))
			require.NoError(t, s.DeploymentFinished(d.Uuid, tc.err, true, "profile", "", ""))
			require.Equal(t, StatusToString(tc.status), d.Status)
			require.NotNil(t, d.EndedAt)
			require.True(t, d.RestartComin.GetValue())
			require.Equal(t, "profile", d.ProfilePath)
			if tc.err != nil {
				require.Equal(t, tc.err.Error(), d.ErrorMsg)
				require.NotContains(t, s.data.DeploymentsSuccessful, d.Uuid)
			} else {
				require.Empty(t, d.ErrorMsg)
				require.Contains(t, s.data.DeploymentsSuccessful, d.Uuid)
			}
			loaded, err := New(bk, tmp+"/state.json", tmp+"/gcroots", 2, 2, 5)
			require.NoError(t, err)
			require.NoError(t, loaded.Load())
			saved, err := loaded.deploymentGet(d.Uuid)
			require.NoError(t, err)
			require.Equal(t, d.Status, saved.Status)
			require.Equal(t, d.ErrorMsg, saved.ErrorMsg)
		})
	}
}
