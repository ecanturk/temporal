package activity

import (
	"context"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	persistencespb "go.temporal.io/server/api/persistence/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	"go.temporal.io/server/common/log"
	"go.temporal.io/server/common/namespace"
	commonnexus "go.temporal.io/server/common/nexus"
	test "go.temporal.io/server/common/testing"
	"go.temporal.io/server/common/testing/protorequire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

func newTestStartRequestValidator(t *testing.T, enabled bool) startRequestValidator {
	return startRequestValidator{
		config: &Config{
			Enabled:                       func(string) bool { return true },
			EnableInternalNexusOperations: func(string) bool { return enabled },
			BlobSizeLimitError:            defaultBlobSizeLimitError,
			BlobSizeLimitWarn:             defaultBlobSizeLimitWarn,
			MaxIDLengthLimit:              func() int { return defaultMaxIDLengthLimit },
			MaxUserMetadataDetailsSize:    defaultMaxUserMetadataDetailsSize,
			MaxUserMetadataSummarySize:    defaultMaxUserMetadataSummarySize,
			DefaultActivityRetryPolicy:    getDefaultRetrySettings,
			StartDelayEnabled:             func(string) bool { return true },
			EnableEagerStart:              func(string) bool { return false },
		},
		logger:        log.NewNoopLogger(),
		linkValidator: test.NewLinksValidator(t, test.NewLinksValidatorConfig()),
	}
}

func newTestInternalStartRequest() *activitypb.StartActivityExecutionRequest {
	return &activitypb.StartActivityExecutionRequest{
		FrontendRequest: &workflowservice.StartActivityExecutionRequest{
			ActivityId:          defaultActivityID,
			ActivityType:        &commonpb.ActivityType{Name: defaultActivityType},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: defaultTaskQueue},
			StartToCloseTimeout: durationpb.New(10 * time.Second),
		},
	}
}

func newTestProcessorContext() chasm.NexusOperationProcessorContext {
	ns := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "ns-id", Name: defaultNamespaceID}, nil, "active")
	return chasm.NexusOperationProcessorContext{Namespace: ns, RequestID: "operation-request-id"}
}

func TestStartActivityExecutionProcessor(t *testing.T) {
	t.Parallel()
	processorCtx := newTestProcessorContext()

	t.Run("normalizes and routes by activity ID", func(t *testing.T) {
		t.Parallel()
		req := newTestInternalStartRequest()
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
		require.Equal(t, "ns-id", req.GetNamespaceId())
		require.Equal(t, defaultNamespaceID, req.GetFrontendRequest().GetNamespace())
		require.Equal(t, "operation-request-id", req.GetFrontendRequest().GetRequestId())
		// Normalization is applied to the request, which is re-serialized as the operation input.
		require.NotNil(t, req.GetFrontendRequest().GetRetryPolicy())
	})

	t.Run("accepts its own request ID", func(t *testing.T) {
		t.Parallel()
		req := newTestInternalStartRequest()
		req.FrontendRequest.RequestId = "operation-request-id"
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
	})

	for _, tc := range []struct {
		name    string
		mutate  func(*activitypb.StartActivityExecutionRequest)
		enabled bool
		wantErr string
	}{
		{name: "disabled", enabled: false, wantErr: "internal ActivityService Nexus operations are disabled"},
		{
			name:    "empty request",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest = nil },
			wantErr: "Request is empty",
		},
		{
			name:    "namespace ID mismatch",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.NamespaceId = "other" },
			wantErr: "does not match namespace ID in context",
		},
		{
			name:    "namespace mismatch",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.Namespace = "other" },
			wantErr: "does not match namespace in context",
		},
		{
			name:    "request ID set",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.RequestId = "caller-request-id" },
			wantErr: "RequestID should not be set",
		},
		{
			name:    "completion callbacks set",
			enabled: true,
			mutate: func(r *activitypb.StartActivityExecutionRequest) {
				r.FrontendRequest.CompletionCallbacks = []*commonpb.Callback{newNexusCallback()}
			},
			wantErr: "CompletionCallbacks should not be set",
		},
		{
			name:    "on-conflict options set",
			enabled: true,
			mutate: func(r *activitypb.StartActivityExecutionRequest) {
				r.FrontendRequest.OnConflictOptions = &commonpb.OnConflictOptions{AttachRequestId: true}
			},
			wantErr: "OnConflictOptions should not be set",
		},
		{
			name:    "use-existing conflict policy",
			enabled: true,
			mutate: func(r *activitypb.StartActivityExecutionRequest) {
				r.FrontendRequest.IdConflictPolicy = enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING
			},
			wantErr: "IdConflictPolicy USE_EXISTING is not supported",
		},
		{
			name:    "eager execution",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.RequestEagerExecution = true },
			wantErr: "RequestEagerExecution is not supported",
		},
		// The same validation as WorkflowService.StartActivityExecution applies.
		{
			name:    "missing activity type",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.ActivityType = nil },
			wantErr: "activityType is not set",
		},
		{
			name:    "missing timeouts",
			enabled: true,
			mutate:  func(r *activitypb.StartActivityExecutionRequest) { r.FrontendRequest.StartToCloseTimeout = nil },
			wantErr: "StartToCloseTimeout or ScheduleToCloseTimeout must be set",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := newTestInternalStartRequest()
			if tc.mutate != nil {
				tc.mutate(req)
			}
			processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, tc.enabled)}
			_, err := processor.ProcessInput(processorCtx, req)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestStartActivityExecutionProcessorTokenLimit(t *testing.T) {
	t.Parallel()
	activityID := strings.Repeat("a", 1000)
	tokenLength, err := internalOperationTokenLength(activityID)
	require.NoError(t, err)
	// The prediction matches the encoding, for a UUID run ID.
	token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
		ActivityId: activityID,
		RunId:      "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5e",
	})
	require.NoError(t, err)
	require.Len(t, token, tokenLength)

	process := func(t *testing.T, limit *int) error {
		ctx := newTestProcessorContext()
		ctx.MaxOperationTokenLength = limit
		req := newTestInternalStartRequest()
		req.FrontendRequest.ActivityId = activityID
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(ctx, req)
		return err
	}

	t.Run("fits", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, process(t, new(tokenLength)))
	})
	t.Run("no known limit", func(t *testing.T) {
		t.Parallel()
		require.NoError(t, process(t, nil))
	})
	for name, limit := range map[string]int{"exceeds": tokenLength - 1, "zero": 0} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			err := process(t, new(limit))
			var invalidArgument *serviceerror.InvalidArgument
			require.ErrorAs(t, err, &invalidArgument)
			require.ErrorContains(t, err, "operation token would exceed the caller's limit")
		})
	}
}

func TestStartActivityExecutionProcessorForCancellation(t *testing.T) {
	t.Parallel()
	cancelCtx := newTestProcessorContext()
	cancelCtx.ForCancellation = true

	t.Run("routes without start admission", func(t *testing.T) {
		t.Parallel()
		// The start would be rejected now: the internal operations are disabled and the start delay is invalid.
		req := newTestInternalStartRequest()
		req.FrontendRequest.StartDelay = durationpb.New(-time.Second)
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, false)}
		res, err := processor.ProcessInput(cancelCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
	})

	t.Run("rejects a request for another namespace", func(t *testing.T) {
		t.Parallel()
		req := newTestInternalStartRequest()
		req.FrontendRequest.Namespace = "other"
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(cancelCtx, req)
		require.ErrorContains(t, err, "does not match namespace in context")
	})

	t.Run("requires an activity ID", func(t *testing.T) {
		t.Parallel()
		req := newTestInternalStartRequest()
		req.FrontendRequest.ActivityId = ""
		processor := startActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		_, err := processor.ProcessInput(cancelCtx, req)
		require.ErrorContains(t, err, "ActivityId is required")
	})
}

func TestInternalNexusServiceRejectsWorkflowCallers(t *testing.T) {
	t.Parallel()
	endpoint := chasm.NewNexusEndpointProcessor()
	endpoint.MustRegisterServiceProcessor(newInternalNexusServiceProcessor(newTestStartRequestValidator(t, true)))
	for _, op := range []string{
		InternalNexusService.StartActivityExecution.Name(),
		InternalNexusService.TerminateActivityExecution.Name(),
	} {
		err := endpoint.CheckWorkflowCall(InternalNexusService.ServiceName, op)
		require.ErrorContains(t, err, "can't be called from a workflow", op)
	}
}

func TestTerminateActivityExecutionProcessor(t *testing.T) {
	t.Parallel()
	processorCtx := newTestProcessorContext()
	newRequest := func() *activitypb.TerminateActivityExecutionRequest {
		return &activitypb.TerminateActivityExecutionRequest{
			FrontendRequest: &workflowservice.TerminateActivityExecutionRequest{
				ActivityId: defaultActivityID,
				RunId:      "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5e",
				Reason:     "terminated by test",
			},
		}
	}

	t.Run("routes by activity ID", func(t *testing.T) {
		t.Parallel()
		req := newRequest()
		processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, true)}
		res, err := processor.ProcessInput(processorCtx, req)
		require.NoError(t, err)
		require.Equal(t, chasm.NexusOperationRoutingKeyExecution{NamespaceID: "ns-id", BusinessID: defaultActivityID}, res.RoutingKey)
		require.Equal(t, "ns-id", req.GetNamespaceId())
		require.Equal(t, defaultNamespaceID, req.GetFrontendRequest().GetNamespace())
		require.Equal(t, "operation-request-id", req.GetFrontendRequest().GetRequestId())
	})

	for _, tc := range []struct {
		name    string
		mutate  func(*activitypb.TerminateActivityExecutionRequest)
		enabled bool
		wantErr string
	}{
		{name: "disabled", enabled: false, wantErr: "internal ActivityService Nexus operations are disabled"},
		{
			name:    "empty request",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityExecutionRequest) { r.FrontendRequest = nil },
			wantErr: "Request is empty",
		},
		{
			name:    "namespace mismatch",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityExecutionRequest) { r.FrontendRequest.Namespace = "other" },
			wantErr: "does not match namespace in context",
		},
		{
			name:    "missing run ID",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityExecutionRequest) { r.FrontendRequest.RunId = "" },
			wantErr: "RunId is required",
		},
		{
			name:    "invalid run ID",
			enabled: true,
			mutate:  func(r *activitypb.TerminateActivityExecutionRequest) { r.FrontendRequest.RunId = "not-a-uuid" },
			wantErr: "invalid run id",
		},
		{
			name:    "request ID set",
			enabled: true,
			mutate: func(r *activitypb.TerminateActivityExecutionRequest) {
				r.FrontendRequest.RequestId = "caller-request-id"
			},
			wantErr: "RequestID should not be set",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			req := newRequest()
			if tc.mutate != nil {
				tc.mutate(req)
			}
			processor := terminateActivityExecutionProcessor{validator: newTestStartRequestValidator(t, tc.enabled)}
			_, err := processor.ProcessInput(processorCtx, req)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestInternalOperationToken(t *testing.T) {
	t.Parallel()

	t.Run("round trip", func(t *testing.T) {
		t.Parallel()
		want := &activitypb.InternalOperationToken{ActivityId: defaultActivityID, RunId: "run-id"}
		token, err := encodeInternalOperationToken(want)
		require.NoError(t, err)
		decoded, err := decodeInternalOperationToken(token)
		require.NoError(t, err)
		protorequire.ProtoEqual(t, want, decoded)
	})

	t.Run("length is bounded by the activity ID length", func(t *testing.T) {
		t.Parallel()
		// Characters that JSON would escape take one byte each in the proto encoding.
		want := &activitypb.InternalOperationToken{
			ActivityId: strings.Repeat("&", defaultMaxIDLengthLimit),
			RunId:      "0f5d0b4e-4f2a-4c1e-9b1a-6a1d2b3c4d5e",
		}
		token, err := encodeInternalOperationToken(want)
		require.NoError(t, err)
		require.Len(t, token, len(`{"v":1,"d":""}`)+base64.URLEncoding.EncodedLen(proto.Size(want)))
		// Well within the caller's default operation token limit (4,096 bytes).
		require.Less(t, len(token), 1500)
		decoded, err := decodeInternalOperationToken(token)
		require.NoError(t, err)
		protorequire.ProtoEqual(t, want, decoded)
	})

	envelope := func(version int, msg *activitypb.InternalOperationToken) string {
		b, err := proto.Marshal(msg)
		require.NoError(t, err)
		return fmt.Sprintf(`{"v":%d,"d":%q}`, version, base64.URLEncoding.EncodeToString(b))
	}
	for _, tc := range []struct {
		name    string
		token   string
		wantErr string
	}{
		{name: "not JSON", token: "not a token", wantErr: "failed to decode"},
		{name: "unknown version", token: envelope(2, &activitypb.InternalOperationToken{ActivityId: "a", RunId: "r"}), wantErr: "unsupported operation token version 2"},
		{name: "not base64", token: `{"v":1,"d":"!!"}`, wantErr: "failed to decode"},
		{name: "not a proto", token: `{"v":1,"d":"` + base64.URLEncoding.EncodeToString([]byte{0xff}) + `"}`, wantErr: "failed to decode"},
		{name: "missing run ID", token: envelope(1, &activitypb.InternalOperationToken{ActivityId: "a"}), wantErr: "missing the activity ID or run ID"},
		{name: "missing activity ID", token: envelope(1, &activitypb.InternalOperationToken{RunId: "r"}), wantErr: "missing the activity ID or run ID"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			_, err := decodeInternalOperationToken(tc.token)
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

// newTestInternalOperationRequest returns a processed internal start request, as the operation handler receives it.
func newTestInternalOperationRequest(requestID string) *activitypb.StartActivityExecutionRequest {
	return &activitypb.StartActivityExecutionRequest{
		NamespaceId: "namespace-id",
		FrontendRequest: &workflowservice.StartActivityExecutionRequest{
			Namespace:           "namespace",
			ActivityId:          "activity-id",
			ActivityType:        &commonpb.ActivityType{Name: "activity-type"},
			TaskQueue:           &taskqueuepb.TaskQueue{Name: "activity-task-queue"},
			StartToCloseTimeout: durationpb.New(time.Minute),
			RequestId:           requestID,
			IdReusePolicy:       enumspb.ACTIVITY_ID_REUSE_POLICY_ALLOW_DUPLICATE,
			IdConflictPolicy:    enumspb.ACTIVITY_ID_CONFLICT_POLICY_FAIL,
		},
	}
}

func startInternalOperation(
	ctx context.Context,
	op *startActivityExecutionOperation,
	requestID string,
) (*nexus.HandlerStartOperationResultAsync, []nexus.Link, error) {
	ctx = nexus.WithHandlerContext(ctx, nexus.HandlerInfo{
		Service:   InternalNexusService.ServiceName,
		Operation: op.Name(),
		Header:    nexus.Header{},
	})
	result, err := op.Start(ctx, newTestInternalOperationRequest(requestID), nexus.StartOperationOptions{
		RequestID:      requestID,
		CallbackURL:    commonnexus.SystemCallbackURL,
		CallbackHeader: nexus.Header{commonnexus.CallbackTokenHeader: "callback-token"},
	})
	if err != nil {
		return nil, nil, err
	}
	async, ok := result.(*nexus.HandlerStartOperationResultAsync)
	if !ok {
		return nil, nil, &unexpectedResultError{result: result}
	}
	return async, nexus.HandlerLinks(ctx), nil
}

type unexpectedResultError struct{ result any }

func (e *unexpectedResultError) Error() string { return "unexpected operation result type" }

func TestStartActivityExecutionOperation(t *testing.T) {
	t.Parallel()

	newOperation := func(t *testing.T, enabled bool) (*startActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return enabled }
		return &startActivityExecutionOperation{handler: h}, ctx
	}

	t.Run("starts asynchronously and attaches the caller's callback", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)

		result, links, err := startInternalOperation(ctx, op, "request-1")
		require.NoError(t, err)
		require.Equal(t, 1, callbackCount(ctx, t))

		// The unit test engine doesn't assign run IDs, so parse without decodeInternalOperationToken's checks.
		// Functional tests cover the run ID.
		token, err := parseInternalOperationToken(result.OperationToken)
		require.NoError(t, err)
		require.Equal(t, "activity-id", token.GetActivityId())

		// The handler links to the run it started.
		require.Equal(t, []nexus.Link{commonnexus.ConvertLinkActivityToNexusLink(&commonpb.Link_Activity{
			Namespace:  "namespace",
			ActivityId: "activity-id",
			RunId:      token.GetRunId(),
		})}, links)
	})

	t.Run("a retry with the same request ID returns the same run without attaching again", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)

		first, _, err := startInternalOperation(ctx, op, "request-1")
		require.NoError(t, err)
		retry, _, err := startInternalOperation(ctx, op, "request-1")
		require.NoError(t, err)
		require.Equal(t, first.OperationToken, retry.OperationToken)
		require.Equal(t, 1, callbackCount(ctx, t))
	})

	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, false)

		_, _, err := startInternalOperation(ctx, op, "request-1")
		require.ErrorIs(t, err, ErrInternalNexusOperationsDisabled)
	})
}

func TestTerminateActivityExecutionOperation(t *testing.T) {
	t.Parallel()

	newOperations := func(t *testing.T, enabled bool) (*startActivityExecutionOperation, *terminateActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return enabled }
		return &startActivityExecutionOperation{handler: h}, &terminateActivityExecutionOperation{handler: h}, ctx
	}
	newRequest := func() *activitypb.TerminateActivityExecutionRequest {
		return &activitypb.TerminateActivityExecutionRequest{
			NamespaceId: "namespace-id",
			FrontendRequest: &workflowservice.TerminateActivityExecutionRequest{
				Namespace:  "namespace",
				ActivityId: "activity-id",
				RequestId:  "terminate-request-id",
				Reason:     "terminated by test",
			},
		}
	}
	activityStatus := func(ctx context.Context, t *testing.T) activitypb.ActivityExecutionStatus {
		ref := chasm.NewComponentRef[*Activity](chasm.ExecutionKey{NamespaceID: "namespace-id", BusinessID: "activity-id"})
		status, err := chasm.ReadComponent(ctx, ref, func(a *Activity, _ chasm.Context, _ any) (activitypb.ActivityExecutionStatus, error) {
			return a.GetStatus(), nil
		}, nil)
		require.NoError(t, err)
		return status
	}

	t.Run("terminates synchronously", func(t *testing.T) {
		t.Parallel()
		start, terminate, ctx := newOperations(t, true)
		_, _, err := startInternalOperation(ctx, start, "start-request-id")
		require.NoError(t, err)

		result, err := terminate.Start(ctx, newRequest(), nexus.StartOperationOptions{})
		require.NoError(t, err)
		require.IsType(t, &nexus.HandlerStartOperationResultSync[*activitypb.TerminateActivityExecutionResponse]{}, result)
		require.Equal(t, activitypb.ACTIVITY_EXECUTION_STATUS_TERMINATED, activityStatus(ctx, t))

		// A retry with the same request ID is deduplicated.
		_, err = terminate.Start(ctx, newRequest(), nexus.StartOperationOptions{})
		require.NoError(t, err)
	})

	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		_, terminate, ctx := newOperations(t, false)
		_, err := terminate.Start(ctx, newRequest(), nexus.StartOperationOptions{})
		require.ErrorIs(t, err, ErrInternalNexusOperationsDisabled)
	})
}

func TestStartActivityExecutionOperationCancel(t *testing.T) {
	t.Parallel()

	nsEntry := namespace.NewLocalNamespaceForTest(
		&persistencespb.NamespaceInfo{Id: "namespace-id", Name: "namespace"}, nil, "active")
	newOperation := func(t *testing.T, enabled bool) (*startActivityExecutionOperation, context.Context) {
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return enabled }
		return &startActivityExecutionOperation{handler: h}, chasm.WithNexusOperationNamespace(ctx, nsEntry)
	}
	// The unit test engine doesn't assign run IDs, so a valid token can't target a started run here; functional tests
	// cover canceling a running activity.
	tokenFor := func(t *testing.T, activityID string) string {
		token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{ActivityId: activityID, RunId: "run-id"})
		require.NoError(t, err)
		return token
	}

	t.Run("rejects an invalid token", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		err := op.Cancel(ctx, "not a token", nexus.CancelOperationOptions{})
		var handlerErr *nexus.HandlerError
		require.ErrorAs(t, err, &handlerErr)
		require.Equal(t, nexus.HandlerErrorTypeBadRequest, handlerErr.Type)
	})

	t.Run("a missing run counts as canceled", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, true)
		require.NoError(t, op.Cancel(ctx, tokenFor(t, "no-such-activity"), nexus.CancelOperationOptions{}))
	})

	t.Run("disabled", func(t *testing.T) {
		t.Parallel()
		op, ctx := newOperation(t, false)
		err := op.Cancel(ctx, tokenFor(t, "activity-id"), nexus.CancelOperationOptions{})
		require.ErrorIs(t, err, ErrInternalNexusOperationsDisabled)
	})

	t.Run("requires the namespace in the context", func(t *testing.T) {
		t.Parallel()
		h, ctx, _ := newStartTestHandler(t)
		h.config.EnableInternalNexusOperations = func(string) bool { return true }
		op := &startActivityExecutionOperation{handler: h}
		err := op.Cancel(ctx, tokenFor(t, "activity-id"), nexus.CancelOperationOptions{})
		require.ErrorContains(t, err, "namespace not set")
	})

}
