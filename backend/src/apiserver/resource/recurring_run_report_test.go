// Copyright 2026 The Kubeflow Authors
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
// https://www.apache.org/licenses/LICENSE-2.0
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package resource

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/kubeflow/pipelines/backend/src/apiserver/client"
	"github.com/kubeflow/pipelines/backend/src/apiserver/common"
	"github.com/kubeflow/pipelines/backend/src/common/util"
	swfapi "github.com/kubeflow/pipelines/backend/src/crd/pkg/apis/scheduledworkflow/v1beta1"
	swfclient "github.com/kubeflow/pipelines/backend/src/crd/pkg/client/clientset/versioned/typed/scheduledworkflow/v1beta1"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type reportValidationClient struct {
	client.SwfClientInterface
	get func(context.Context, string) (*swfapi.ScheduledWorkflow, error)
}

func (c *reportValidationClient) ScheduledWorkflow(namespace string) swfclient.ScheduledWorkflowInterface {
	return &reportValidationWorkflowClient{ScheduledWorkflowInterface: c.SwfClientInterface.ScheduledWorkflow(namespace), get: c.get}
}

type reportValidationWorkflowClient struct {
	swfclient.ScheduledWorkflowInterface
	get func(context.Context, string) (*swfapi.ScheduledWorkflow, error)
}

func (c *reportValidationWorkflowClient) Get(ctx context.Context, name string, _ metav1.GetOptions) (*swfapi.ScheduledWorkflow, error) {
	return c.get(ctx, name)
}

func TestReportScheduledWorkflowResource_StaleReportPreservesAPIMode(t *testing.T) {
	for _, enabled := range []bool{false, true} {
		name := "disable"
		if enabled {
			name = "enable"
		}
		t.Run(name, func(t *testing.T) {
			store, manager, job := initWithJob(t)
			defer store.Close()
			require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, !enabled))
			swfClient := manager.getScheduledWorkflowClient(job.Namespace)
			old, err := swfClient.Get(context.Background(), job.K8SName, metav1.GetOptions{})
			require.NoError(t, err)
			stale := old.DeepCopy()
			stale.Generation = 1
			stale.Spec.Enabled = !enabled
			require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, enabled))
			live, err := swfClient.Get(context.Background(), job.K8SName, metav1.GetOptions{})
			require.NoError(t, err)
			live = live.DeepCopy()
			live.Spec.Enabled = enabled
			live.Generation = 2 // The fake client does not advance CR generations.
			manager.swfClient = &reportValidationClient{SwfClientInterface: manager.swfClient, get: func(ctx context.Context, name string) (*swfapi.ScheduledWorkflow, error) {
				_, bounded := ctx.Deadline()
				require.True(t, bounded, "the live read must not hold a row lock indefinitely")
				require.Equal(t, job.K8SName, name)
				return live.DeepCopy(), nil
			}}
			require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(stale)))
			stored, err := manager.GetJob(job.UUID)
			require.NoError(t, err)
			require.Equal(t, enabled, stored.Enabled, "a stale report must not reverse a completed API change")
		})
	}
}

func TestReportScheduledWorkflowResource_CurrentGenerationAcceptsDirectEdit(t *testing.T) {
	store, manager, job := initWithJob(t)
	defer store.Close()
	client := manager.getScheduledWorkflowClient(job.Namespace)
	live, err := client.Get(context.Background(), job.K8SName, metav1.GetOptions{})
	require.NoError(t, err)
	live = live.DeepCopy()
	live.Generation = 2
	live.Spec.Enabled = false
	_, err = client.Update(context.Background(), live)
	require.NoError(t, err)
	require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(live.DeepCopy())))
	stored, err := manager.GetJob(job.UUID)
	require.NoError(t, err)
	require.False(t, stored.Enabled, "current direct Kubernetes edits must still sync to the API")
}

func TestReportScheduledWorkflowResource_LiveReadFailsClosed(t *testing.T) {
	for _, scenario := range []string{"unavailable", "deleted", "replaced", "wrong-namespace", "nil"} {
		t.Run(scenario, func(t *testing.T) {
			store, manager, job := initWithJob(t)
			defer store.Close()
			client := manager.getScheduledWorkflowClient(job.Namespace)
			live, err := client.Get(context.Background(), job.K8SName, metav1.GetOptions{})
			require.NoError(t, err)
			report := live.DeepCopy()
			report.Spec.Enabled = false
			before, err := manager.GetJob(job.UUID)
			require.NoError(t, err)
			if scenario == "deleted" {
				require.NoError(t, client.Delete(context.Background(), job.K8SName, &metav1.DeleteOptions{}))
			} else {
				manager.swfClient = &reportValidationClient{SwfClientInterface: manager.swfClient, get: func(ctx context.Context, _ string) (*swfapi.ScheduledWorkflow, error) {
					_, bounded := ctx.Deadline()
					require.True(t, bounded)
					current := live.DeepCopy()
					switch scenario {
					case "unavailable":
						return nil, errors.New("Kubernetes unavailable")
					case "replaced":
						current.UID = "another-job"
					case "wrong-namespace":
						current.Namespace = "another-namespace"
					case "nil":
						return nil, nil
					}
					return current, nil
				}}
			}
			require.Error(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(report)))
			after, err := manager.GetJob(job.UUID)
			require.NoError(t, err)
			require.Equal(t, before, after)
		})
	}
}

type generationTrackingClient struct {
	client.SwfClientInterface
}

func (c *generationTrackingClient) ScheduledWorkflow(namespace string) swfclient.ScheduledWorkflowInterface {
	return &generationTrackingWorkflowClient{ScheduledWorkflowInterface: c.SwfClientInterface.ScheduledWorkflow(namespace)}
}

type generationTrackingWorkflowClient struct {
	swfclient.ScheduledWorkflowInterface
}

func (c *generationTrackingWorkflowClient) Create(ctx context.Context, swf *swfapi.ScheduledWorkflow) (*swfapi.ScheduledWorkflow, error) {
	created, err := c.ScheduledWorkflowInterface.Create(ctx, swf)
	if err != nil {
		return nil, err
	}
	if created.Generation == 0 {
		created.Generation = 1
	}
	_, err = c.ScheduledWorkflowInterface.Update(ctx, created)
	return created, err
}

func (c *generationTrackingWorkflowClient) Patch(ctx context.Context, name string, pt types.PatchType, data []byte, subresources ...string) (*swfapi.ScheduledWorkflow, error) {
	current, err := c.ScheduledWorkflowInterface.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, err
	}
	var payload struct {
		Spec struct {
			Enabled *bool `json:"enabled"`
		} `json:"spec"`
	}
	if err := json.Unmarshal(data, &payload); err == nil && payload.Spec.Enabled != nil {
		updated := current.DeepCopy()
		if updated.Spec.Enabled != *payload.Spec.Enabled {
			updated.Spec.Enabled = *payload.Spec.Enabled
			updated.Generation++
		}
		return c.ScheduledWorkflowInterface.Update(ctx, updated)
	}
	return current, nil
}

func TestChangeJobMode_RapidToggleAndDelayedController(t *testing.T) {
	store, manager, job := initWithJob(t)
	defer store.Close()

	manager.swfClient = &generationTrackingClient{SwfClientInterface: manager.swfClient}
	swfClient := manager.getScheduledWorkflowClient(job.Namespace)

	// Simulate initial CR generation 1 reconciled by controller.
	cr, err := swfClient.Get(context.Background(), job.K8SName, metav1.GetOptions{})
	require.NoError(t, err)
	cr = cr.DeepCopy()
	cr.Generation = 1
	cr.Spec.Enabled = true
	cr.Status.ObservedGeneration = 1
	_, err = swfClient.Update(context.Background(), cr)
	require.NoError(t, err)
	require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(cr.DeepCopy())))

	// Rapid toggle: disable (gen=2) then immediately enable (gen=3) before controller runs.
	require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, false))
	require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, true))

	stored, err := manager.GetJob(job.UUID)
	require.NoError(t, err)
	require.True(t, stored.Enabled)
	require.Equal(t, int64(3), stored.DesiredGeneration)
	require.Equal(t, int64(1), stored.ObservedGeneration)

	// Delayed report from generation 1 (still ENABLED) must not satisfy DesiredGeneration=3.
	require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(cr.DeepCopy())))
	stored, err = manager.GetJob(job.UUID)
	require.NoError(t, err)
	require.Equal(t, int64(1), stored.ObservedGeneration)

	// Unreconciled generation 3 event (Status.ObservedGeneration still 1) must not mark gen 3 observed.
	crGen3Unreconciled := cr.DeepCopy()
	crGen3Unreconciled.Generation = 3
	crGen3Unreconciled.Spec.Enabled = true
	crGen3Unreconciled.Status.ObservedGeneration = 1
	_, err = swfClient.Update(context.Background(), crGen3Unreconciled)
	require.NoError(t, err)
	require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(crGen3Unreconciled.DeepCopy())))
	stored, err = manager.GetJob(job.UUID)
	require.NoError(t, err)
	require.Equal(t, int64(1), stored.ObservedGeneration)

	// Controller finishes reconciling generation 3 -> ObservedGeneration catches up to DesiredGeneration.
	crGen3Reconciled := crGen3Unreconciled.DeepCopy()
	crGen3Reconciled.Status.ObservedGeneration = 3
	_, err = swfClient.Update(context.Background(), crGen3Reconciled)
	require.NoError(t, err)
	require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(crGen3Reconciled.DeepCopy())))
	stored, err = manager.GetJob(job.UUID)
	require.NoError(t, err)
	require.Equal(t, int64(3), stored.ObservedGeneration)
	require.NotNil(t, stored.ObservedEnabled)
	require.True(t, *stored.ObservedEnabled)
}

func TestDisableJob_MissingCRAndOneOffRunReconciliation(t *testing.T) {
	t.Run("missing CR on disable reconciles immediately", func(t *testing.T) {
		for _, multiUser := range []bool{false, true} {
			name := "single-user"
			if multiUser {
				name = "multi-user"
			}
			t.Run(name, func(t *testing.T) {
				if multiUser {
					t.Setenv(common.MultiUserMode, "true")
				}
				store, manager, job := initWithJob(t)
				defer store.Close()

				require.NoError(t, manager.getScheduledWorkflowClient(job.Namespace).Delete(context.Background(), job.K8SName, &metav1.DeleteOptions{}))
				require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, false))

				stored, err := manager.GetJob(job.UUID)
				require.NoError(t, err)
				require.False(t, stored.Enabled)
				require.NotNil(t, stored.ObservedEnabled)
				require.False(t, *stored.ObservedEnabled)
				require.GreaterOrEqual(t, stored.ObservedGeneration, stored.DesiredGeneration)
			})
		}
	})

	t.Run("one-off run report records disabled observation even when Conditions remain RUNNING", func(t *testing.T) {
		store, manager, job := initWithJob(t)
		defer store.Close()
		manager.swfClient = &generationTrackingClient{SwfClientInterface: manager.swfClient}
		swfClient := manager.getScheduledWorkflowClient(job.Namespace)

		cr, err := swfClient.Get(context.Background(), job.K8SName, metav1.GetOptions{})
		require.NoError(t, err)
		cr = cr.DeepCopy()
		cr.Generation = 1
		cr.Spec.Enabled = true
		cr.Status.ObservedGeneration = 1
		cr.Status.Conditions = []swfapi.ScheduledWorkflowCondition{{Type: swfapi.ScheduledWorkflowRunning}}
		_, err = swfClient.Update(context.Background(), cr)
		require.NoError(t, err)
		require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(cr.DeepCopy())))

		require.NoError(t, manager.ChangeJobMode(context.Background(), job.UUID, false))

		// Controller reconciles gen 2: Conditions stays Running for one-off run, ObservedGeneration bumps to 2.
		cr.Generation = 2
		cr.Spec.Enabled = false
		cr.Status.ObservedGeneration = 2
		_, err = swfClient.Update(context.Background(), cr)
		require.NoError(t, err)
		require.NoError(t, manager.ReportScheduledWorkflowResource(util.NewScheduledWorkflow(cr.DeepCopy())))

		stored, err := manager.GetJob(job.UUID)
		require.NoError(t, err)
		require.False(t, stored.Enabled)
		require.Equal(t, "ENABLED", stored.Conditions)
		require.Equal(t, int64(2), stored.DesiredGeneration)
		require.Equal(t, int64(2), stored.ObservedGeneration)
		require.NotNil(t, stored.ObservedEnabled)
		require.False(t, *stored.ObservedEnabled)
	})
}
