package tests

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm/lib/activity"
	chasmtests "go.temporal.io/server/chasm/lib/tests"
	testspb "go.temporal.io/server/chasm/lib/tests/gen/testspb/v1"
	"go.temporal.io/server/common/dynamicconfig"
	"go.temporal.io/server/common/payloads"
	"go.temporal.io/server/common/testing/await"
	"go.temporal.io/server/common/testing/parallelsuite"
	"google.golang.org/protobuf/types/known/durationpb"
)

// standaloneActivityNexusCancelSuite covers canceling standalone activities by canceling the internal
// ActivityService.StartActivityExecution operation that started them, through standard Nexus cancellation.
type standaloneActivityNexusCancelSuite struct {
	parallelsuite.Suite[*standaloneActivityNexusCancelSuite]
}

func TestStandaloneActivityNexusCancelSuite(t *testing.T) {
	parallelsuite.Run(t, &standaloneActivityNexusCancelSuite{})
}

// requestCancel requests Nexus cancellation of the caller's Operation under key.
func (e *activityNexusEnv) requestCancel(key, requestID string) error {
	_, err := chasmtests.RequestCancelNexusCallerOperationHandler(e.chasmCtx, chasmtests.RequestCancelNexusCallerOperationRequest{
		NamespaceID: e.NamespaceID(),
		CallerID:    e.callerID,
		Key:         key,
		RequestID:   requestID,
	})
	return err
}

// awaitCancellationStatus waits until the caller records the given cancellation status for the Operation under key.
func (e *activityNexusEnv) awaitCancellationStatus(
	key string,
	status testspb.TestNexusCallerCancellationStatus,
) *testspb.TestNexusCallerOperation {
	e.t.Helper()
	var record *testspb.TestNexusCallerOperation
	await.Require(e.chasmCtx, e.t, func(t *await.T) {
		state, err := chasmtests.DescribeNexusCallerHandler(e.chasmCtx, chasmtests.DescribeNexusCallerRequest{
			NamespaceID: e.NamespaceID(),
			CallerID:    e.callerID,
		})
		require.NoError(t, err)
		record = state.GetOperations()[key]
		require.Equal(t, status, record.GetCancellationStatus())
	}, await.Timeout(30*time.Second), await.Messagef("waiting for cancellation of operation %q to be %v", key, status))
	return record
}

// TestCancelBeforeAttempt covers canceling an activity no worker has picked up: the activity is canceled at once, and
// the start operation completes as canceled.
func (s *standaloneActivityNexusCancelSuite) TestCancelBeforeAttempt() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)

	s.NoError(env.requestCancel("start", "cancel-request"))
	env.awaitCancellationStatus("start", testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_SUCCEEDED)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_CANCELED)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED, env.describeActivity(activityID, runID).GetInfo().GetStatus())
}

// TestCancelDuringAttempt covers canceling an activity a worker is running: cancellation is requested, the worker
// learns of it from its heartbeat and acknowledges it, and the start operation completes as canceled.
func (s *standaloneActivityNexusCancelSuite) TestCancelDuringAttempt() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)
	task := env.pollActivityTask()

	s.NoError(env.requestCancel("start", "cancel-request"))
	env.awaitCancellationStatus("start", testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_SUCCEEDED)
	// Accepting the cancellation request doesn't close the activity.
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED)
	s.Equal(enumspb.PENDING_ACTIVITY_STATE_CANCEL_REQUESTED, env.describeActivity(activityID, runID).GetInfo().GetRunState())

	heartbeat, err := env.FrontendClient().RecordActivityTaskHeartbeat(env.chasmCtx, &workflowservice.RecordActivityTaskHeartbeatRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Identity:  env.Tv().WorkerIdentity(),
	})
	s.NoError(err)
	s.True(heartbeat.GetCancelRequested())

	_, err = env.FrontendClient().RespondActivityTaskCanceled(env.chasmCtx, &workflowservice.RespondActivityTaskCanceledRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Details:   payloads.EncodeString("canceled"),
		Identity:  env.Tv().WorkerIdentity(),
	})
	s.NoError(err)

	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_CANCELED)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED, env.describeActivity(activityID, runID).GetInfo().GetStatus())
}

// TestCancelAfterClose covers canceling after the activity completed: the caller's Operation is already closed, so
// the request is rejected and the outcome is kept.
func (s *standaloneActivityNexusCancelSuite) TestCancelAfterClose() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	env.startActivity("start", "start-request", activityID)

	task := env.pollActivityTask()
	_, err := env.FrontendClient().RespondActivityTaskCompleted(env.chasmCtx, &workflowservice.RespondActivityTaskCompletedRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Result:    payloads.EncodeString("result"),
		Identity:  env.Tv().WorkerIdentity(),
	})
	s.NoError(err)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)

	s.ErrorContains(env.requestCancel("start", "cancel-request"), "already completed")
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_SUCCEEDED)
}

// TestCancelAfterAnotherCaller characterizes the race the Scheduled Primitives blueprint leaves open: another caller
// requests cancellation first, with a different request ID, so the activity rejects the Nexus cancellation request.
// The activity still closes as canceled once the worker acknowledges, and the start operation reports it.
func (s *standaloneActivityNexusCancelSuite) TestCancelAfterAnotherCaller() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()
	runID := env.startActivity("start", "start-request", activityID)
	task := env.pollActivityTask()

	_, err := env.FrontendClient().RequestCancelActivityExecution(env.chasmCtx, &workflowservice.RequestCancelActivityExecutionRequest{
		Namespace:  env.Namespace().String(),
		ActivityId: activityID,
		RunId:      runID,
		RequestId:  "user-request",
		Reason:     "canceled by user",
	})
	s.NoError(err)

	s.NoError(env.requestCancel("start", "cancel-request"))
	failed := env.awaitCancellationStatus("start", testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_FAILED)
	s.Contains(failureMessages(failed.GetCancellationFailure()), "cancellation already requested with request ID user-request")

	_, err = env.FrontendClient().RespondActivityTaskCanceled(env.chasmCtx, &workflowservice.RespondActivityTaskCanceledRequest{
		Namespace: env.Namespace().String(),
		TaskToken: task.GetTaskToken(),
		Identity:  env.Tv().WorkerIdentity(),
	})
	s.NoError(err)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_CANCELED)
}

// TestCancelAfterStartSettingChanged covers canceling after a setting that start admission checks has changed: the
// activity was started with a start delay, then start delays were disabled for the namespace. Routing the
// cancellation doesn't re-admit the start, so the activity is still canceled.
func (s *standaloneActivityNexusCancelSuite) TestCancelAfterStartSettingChanged() {
	env := newActivityNexusEnv(s.T(), s.Context(), true)
	activityID := env.Tv().ActivityID()

	req := env.newStartRequest(activityID)
	req.FrontendRequest.StartDelay = durationpb.New(time.Hour)
	env.scheduleStart("start", "start-request", req)
	runID := activityLinkRunID(s.T(),
		env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_STARTED).GetLinks())

	env.GetTestCluster().OverrideDynamicConfig(s.T(), activity.StartDelayEnabled, []dynamicconfig.ConstrainedValue{
		{Constraints: dynamicconfig.Constraints{Namespace: env.Namespace().String()}, Value: false},
	})

	s.NoError(env.requestCancel("start", "cancel-request"))
	env.awaitCancellationStatus("start", testspb.TEST_NEXUS_CALLER_CANCELLATION_STATUS_SUCCEEDED)
	env.awaitOperationStatus("start", testspb.TEST_NEXUS_CALLER_OPERATION_STATUS_CANCELED)
	s.Equal(enumspb.ACTIVITY_EXECUTION_STATUS_CANCELED, env.describeActivity(activityID, runID).GetInfo().GetStatus())
}
