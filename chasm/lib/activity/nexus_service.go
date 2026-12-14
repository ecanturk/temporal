package activity

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/nexus-rpc/sdk-go/nexus"
	commonpb "go.temporal.io/api/common/v1"
	enumspb "go.temporal.io/api/enums/v1"
	"go.temporal.io/api/serviceerror"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/server/chasm"
	"go.temporal.io/server/chasm/lib/activity/gen/activitypb/v1"
	commonnexus "go.temporal.io/server/common/nexus"
	"google.golang.org/protobuf/proto"
)

// InternalNexusService references the operations of the activity library's internal ActivityService on the
// __temporal_system Nexus endpoint. It is named after, and uses the request types of, the library's internal gRPC
// ActivityService. Its operations are registered with chasm.WithInternalCallersOnly: only server components, such as
// the scheduler, can call them.
//
// StartActivityExecution completes with the activity's outcome: on success, its result is the activity's first result
// payload, delivered as-is, so its output is typed as an opaque payload.
var InternalNexusService = struct {
	ServiceName                string
	StartActivityExecution     nexus.OperationReference[*activitypb.StartActivityExecutionRequest, *commonpb.Payload]
	TerminateActivityExecution nexus.OperationReference[*activitypb.TerminateActivityExecutionRequest, *activitypb.TerminateActivityExecutionResponse]
}{
	ServiceName:                activitypb.ActivityService_ServiceDesc.ServiceName,
	StartActivityExecution:     nexus.NewOperationReference[*activitypb.StartActivityExecutionRequest, *commonpb.Payload]("StartActivityExecution"),
	TerminateActivityExecution: nexus.NewOperationReference[*activitypb.TerminateActivityExecutionRequest, *activitypb.TerminateActivityExecutionResponse]("TerminateActivityExecution"),
}

var ErrInternalNexusOperationsDisabled = serviceerror.NewUnimplemented("internal ActivityService Nexus operations are disabled")

// internalOperationTokenVersion is the version of the operation token envelope that this server writes.
const internalOperationTokenVersion = 1

// internalOperationTokenEnvelope is the operation token of an asynchronous internal ActivityService operation, in the
// same form as the server's Nexus callback tokens: a versioned JSON envelope around a base64-encoded
// activitypb.InternalOperationToken. Proto encoding doesn't escape the activity ID, so the token's length is bounded by
// the activity ID length.
type internalOperationTokenEnvelope struct {
	Version int    `json:"v"`
	Data    string `json:"d"`
}

func encodeInternalOperationToken(t *activitypb.InternalOperationToken) (string, error) {
	b, err := proto.Marshal(t)
	if err != nil {
		return "", fmt.Errorf("failed to encode operation token: %w", err)
	}
	b, err = json.Marshal(internalOperationTokenEnvelope{
		Version: internalOperationTokenVersion,
		Data:    base64.URLEncoding.EncodeToString(b),
	})
	if err != nil {
		return "", fmt.Errorf("failed to encode operation token: %w", err)
	}
	return string(b), nil
}

// parseInternalOperationToken decodes a token written by encodeInternalOperationToken, without checking its fields.
func parseInternalOperationToken(token string) (*activitypb.InternalOperationToken, error) {
	var envelope internalOperationTokenEnvelope
	if err := json.Unmarshal([]byte(token), &envelope); err != nil {
		return nil, fmt.Errorf("failed to decode operation token: %w", err)
	}
	if envelope.Version != internalOperationTokenVersion {
		return nil, fmt.Errorf("unsupported operation token version %d", envelope.Version)
	}
	b, err := base64.URLEncoding.DecodeString(envelope.Data)
	if err != nil {
		return nil, fmt.Errorf("failed to decode operation token: %w", err)
	}
	t := &activitypb.InternalOperationToken{}
	if err := proto.Unmarshal(b, t); err != nil {
		return nil, fmt.Errorf("failed to decode operation token: %w", err)
	}
	return t, nil
}

// decodeInternalOperationToken decodes a token and checks that it identifies an activity run.
func decodeInternalOperationToken(token string) (*activitypb.InternalOperationToken, error) {
	t, err := parseInternalOperationToken(token)
	if err != nil {
		return nil, err
	}
	if t.GetActivityId() == "" || t.GetRunId() == "" {
		return nil, errors.New("operation token is missing the activity ID or run ID")
	}
	return t, nil
}

// placeholderRunID has the length of every run ID, a UUID string.
const placeholderRunID = "00000000-0000-0000-0000-000000000000"

// internalOperationTokenLength returns the length of the token the start operation returns for an activity ID.
func internalOperationTokenLength(activityID string) (int, error) {
	token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
		ActivityId: activityID,
		RunId:      placeholderRunID,
	})
	return len(token), err
}

// startActivityExecutionOperation starts a standalone activity. It runs on the history shard that owns the activity.
// It starts asynchronously once the activity execution is created. The caller's callback is attached to the activity
// as a completion callback, so the operation completes with the activity's outcome. Canceling the operation requests
// cancellation of the activity.
type startActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.StartActivityExecutionRequest, *commonpb.Payload]

	handler *handler
}

func (o *startActivityExecutionOperation) Name() string {
	return InternalNexusService.StartActivityExecution.Name()
}

func (o *startActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.StartActivityExecutionRequest,
	options nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*commonpb.Payload], error) {
	// The processor validated and normalized the request and set its request ID to the operation's, so a retried
	// start finds the activity it already created.
	req = proto.CloneOf(req)
	frontendReq := req.GetFrontendRequest()
	if !o.handler.config.EnableInternalNexusOperations(frontendReq.GetNamespace()) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	if options.CallbackURL != "" {
		frontendReq.CompletionCallbacks = []*commonpb.Callback{{
			Variant: &commonpb.Callback_Nexus_{
				Nexus: &commonpb.Callback_Nexus{Url: options.CallbackURL, Header: options.CallbackHeader},
			},
		}}
	}
	resp, err := o.handler.StartActivityExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	runID := resp.GetFrontendResponse().GetRunId()
	nexus.AddHandlerLinks(ctx, commonnexus.ConvertLinkActivityToNexusLink(&commonpb.Link_Activity{
		Namespace:  frontendReq.GetNamespace(),
		ActivityId: frontendReq.GetActivityId(),
		RunId:      runID,
	}))

	token, err := encodeInternalOperationToken(&activitypb.InternalOperationToken{
		ActivityId: frontendReq.GetActivityId(),
		RunId:      runID,
	})
	if err != nil {
		return nil, serviceerror.NewInternal(err.Error())
	}
	return &nexus.HandlerStartOperationResultAsync{OperationToken: token}, nil
}

// Cancel requests cancellation of the activity run the operation started. The operation completes when the activity
// closes, through the callback attached when it started.
func (o *startActivityExecutionOperation) Cancel(ctx context.Context, token string, _ nexus.CancelOperationOptions) error {
	decoded, err := decodeInternalOperationToken(token)
	if err != nil {
		return nexus.NewHandlerErrorf(nexus.HandlerErrorTypeBadRequest, "invalid operation token: %v", err)
	}
	ns, ok := chasm.NexusOperationNamespace(ctx)
	if !ok {
		return serviceerror.NewInternal("system Nexus operation namespace not set")
	}
	// Disabling the internal operations also disables canceling runs they already started; the activities keep running
	// until they close on their own or are canceled through the frontend.
	if !o.handler.config.EnableInternalNexusOperations(ns.Name().String()) {
		return ErrInternalNexusOperationsDisabled
	}
	_, err = o.handler.RequestCancelActivityExecution(ctx, &activitypb.RequestCancelActivityExecutionRequest{
		NamespaceId: ns.ID().String(),
		FrontendRequest: &workflowservice.RequestCancelActivityExecutionRequest{
			Namespace:  ns.Name().String(),
			ActivityId: decoded.GetActivityId(),
			// Target the started run, so a delayed cancel can't affect a newer run that reuses the activity ID.
			RunId: decoded.GetRunId(),
			// Stable across retries of this cancellation, so the activity deduplicates them.
			RequestId: "nexus-cancel-" + decoded.GetRunId(),
			Reason:    "canceled by Nexus operation caller",
		},
	})
	// The run no longer exists, so there is nothing left to cancel.
	if _, ok := errors.AsType[*serviceerror.NotFound](err); ok {
		return nil
	}
	return err
}

// terminateActivityExecutionOperation synchronously terminates a standalone activity run. It runs on the history
// shard that owns the activity. Its success means the termination was accepted; the caller learns that the activity
// closed from the operation that started it.
type terminateActivityExecutionOperation struct {
	nexus.UnimplementedOperation[*activitypb.TerminateActivityExecutionRequest, *activitypb.TerminateActivityExecutionResponse]

	handler *handler
}

func (o *terminateActivityExecutionOperation) Name() string {
	return InternalNexusService.TerminateActivityExecution.Name()
}

func (o *terminateActivityExecutionOperation) Start(
	ctx context.Context,
	req *activitypb.TerminateActivityExecutionRequest,
	_ nexus.StartOperationOptions,
) (nexus.HandlerStartOperationResult[*activitypb.TerminateActivityExecutionResponse], error) {
	if !o.handler.config.EnableInternalNexusOperations(req.GetFrontendRequest().GetNamespace()) {
		return nil, ErrInternalNexusOperationsDisabled
	}
	resp, err := o.handler.TerminateActivityExecution(ctx, req)
	if err != nil {
		return nil, err
	}
	return &nexus.HandlerStartOperationResultSync[*activitypb.TerminateActivityExecutionResponse]{Value: resp}, nil
}

// validateInternalRequest checks that an internal request targets the caller's namespace, and fills in the namespace
// fields if they're unset.
func validateInternalRequest(ctx chasm.NexusOperationProcessorContext, namespaceID *string, namespaceName *string) error {
	nsID, nsName := ctx.Namespace.ID().String(), ctx.Namespace.Name().String()
	if *namespaceID == "" {
		*namespaceID = nsID
	} else if *namespaceID != nsID {
		return serviceerror.NewInvalidArgumentf("namespace ID in request %q does not match namespace ID in context %q", *namespaceID, nsID)
	}
	if *namespaceName == "" {
		*namespaceName = nsName
	} else if *namespaceName != nsName {
		return serviceerror.NewInvalidArgumentf("namespace in request %q does not match namespace in context %q", *namespaceName, nsName)
	}
	return nil
}

// checkInternalOperationsEnabled returns an error if standalone activities or their internal Nexus operations are
// disabled for the namespace.
func checkInternalOperationsEnabled(config *Config, namespaceName string) error {
	if !config.Enabled(namespaceName) {
		return ErrStandaloneActivityDisabled
	}
	if !config.EnableInternalNexusOperations(namespaceName) {
		return ErrInternalNexusOperationsDisabled
	}
	return nil
}

// startActivityExecutionProcessor validates and normalizes StartActivityExecution input on the caller's history host,
// with the same validation as WorkflowService.StartActivityExecution, and routes the operation to the shard that owns
// the activity.
type startActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p startActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.StartActivityExecutionRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req.GetFrontendRequest() == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	frontendReq := req.GetFrontendRequest()
	if ctx.ForCancellation {
		// Routing a cancellation of an activity this operation already started: only find its shard. Start admission
		// doesn't apply, and settings it checks may have changed since the start. The cancel handler checks whether
		// the internal operations are enabled.
		if err := validateInternalRequest(ctx, &req.NamespaceId, &frontendReq.Namespace); err != nil {
			return nil, err
		}
		if frontendReq.GetActivityId() == "" {
			return nil, serviceerror.NewInvalidArgument("ActivityId is required")
		}
		return &chasm.NexusOperationProcessorResult{
			RoutingKey: chasm.NexusOperationRoutingKeyExecution{
				NamespaceID: req.GetNamespaceId(),
				BusinessID:  frontendReq.GetActivityId(),
			},
		}, nil
	}
	if err := checkInternalOperationsEnabled(p.validator.config, ctx.Namespace.Name().String()); err != nil {
		return nil, err
	}
	if err := validateInternalRequest(ctx, &req.NamespaceId, &frontendReq.Namespace); err != nil {
		return nil, err
	}
	// The request ID is the operation's. Accept it if already set, e.g. if a caller re-processes stored input that
	// was serialized after processing.
	if frontendReq.GetRequestId() != "" && frontendReq.GetRequestId() != ctx.RequestID {
		return nil, serviceerror.NewInvalidArgument("RequestID should not be set on the request")
	}
	frontendReq.RequestId = ctx.RequestID
	// The operation's own callback is the only completion callback; it's attached by the handler.
	if len(frontendReq.GetCompletionCallbacks()) > 0 {
		return nil, serviceerror.NewInvalidArgument("CompletionCallbacks should not be set on the request")
	}
	if frontendReq.GetOnConflictOptions() != nil {
		return nil, serviceerror.NewInvalidArgument("OnConflictOptions should not be set on the request")
	}
	// With USE_EXISTING, a start for an activity ID that's already running returns that activity without attaching the
	// operation's callback, so the operation would never complete. Only a retry of this operation, which carries its
	// request ID, may return an existing run.
	if frontendReq.GetIdConflictPolicy() == enumspb.ACTIVITY_ID_CONFLICT_POLICY_USE_EXISTING {
		return nil, serviceerror.NewInvalidArgument("IdConflictPolicy USE_EXISTING is not supported")
	}
	// An eager start hands the first attempt's task back in the start response, which the operation can't deliver to
	// a worker.
	if frontendReq.GetRequestEagerExecution() {
		return nil, serviceerror.NewInvalidArgument("RequestEagerExecution is not supported")
	}

	// No callbacks are validated here (they're rejected above), so validation doesn't need a request context.
	validated, err := p.validator.validateAndPopulate(context.Background(), frontendReq)
	if err != nil {
		return nil, err
	}
	// validateAndPopulate returns a clone. Copy the normalized request back, so it's the one re-serialized.
	req.FrontendRequest = validated

	// The caller fails a start whose token exceeds its limit only after the activity was created, so check first.
	// A configured limit of zero is enforced: the caller then rejects every token.
	if limit := ctx.MaxOperationTokenLength; limit != nil {
		tokenLength, err := internalOperationTokenLength(validated.GetActivityId())
		if err != nil {
			return nil, serviceerror.NewInternal(err.Error())
		}
		if tokenLength > *limit {
			return nil, serviceerror.NewInvalidArgumentf(
				"ActivityId is too long: the operation token would exceed the caller's limit (%d/%d)", tokenLength, *limit)
		}
	}

	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  validated.GetActivityId(),
		},
	}, nil
}

// terminateActivityExecutionProcessor validates TerminateActivityExecution input, with the same validation as
// WorkflowService.TerminateActivityExecution, and routes the operation to the shard that owns the activity.
type terminateActivityExecutionProcessor struct {
	validator startRequestValidator
}

func (p terminateActivityExecutionProcessor) ProcessInput(
	ctx chasm.NexusOperationProcessorContext,
	req *activitypb.TerminateActivityExecutionRequest,
) (*chasm.NexusOperationProcessorResult, error) {
	if req.GetFrontendRequest() == nil {
		return nil, serviceerror.NewInvalidArgument("Request is empty")
	}
	config := p.validator.config
	if err := checkInternalOperationsEnabled(config, ctx.Namespace.Name().String()); err != nil {
		return nil, err
	}
	frontendReq := req.GetFrontendRequest()
	if err := validateInternalRequest(ctx, &req.NamespaceId, &frontendReq.Namespace); err != nil {
		return nil, err
	}
	// Target a specific run, so a delayed request can't terminate a newer run that reuses the activity ID.
	if frontendReq.GetRunId() == "" {
		return nil, serviceerror.NewInvalidArgument("RunId is required")
	}
	// The request ID is the operation's, so retries of the operation are deduplicated by the activity.
	if frontendReq.GetRequestId() != "" && frontendReq.GetRequestId() != ctx.RequestID {
		return nil, serviceerror.NewInvalidArgument("RequestID should not be set on the request")
	}
	frontendReq.RequestId = ctx.RequestID
	if err := validateAndNormalizeTerminateActivityExecutionRequest(
		frontendReq,
		config.MaxIDLengthLimit(),
		config.BlobSizeLimitError,
		config.BlobSizeLimitWarn,
		p.validator.logger,
	); err != nil {
		return nil, err
	}
	return &chasm.NexusOperationProcessorResult{
		RoutingKey: chasm.NexusOperationRoutingKeyExecution{
			NamespaceID: req.GetNamespaceId(),
			BusinessID:  frontendReq.GetActivityId(),
		},
	}, nil
}

func newInternalNexusService(h *handler) *nexus.Service {
	svc := nexus.NewService(InternalNexusService.ServiceName)
	svc.MustRegister(
		&startActivityExecutionOperation{handler: h},
		&terminateActivityExecutionOperation{handler: h},
	)
	return svc
}

func newInternalNexusServiceProcessor(validator startRequestValidator) *chasm.NexusServiceProcessor {
	sp := chasm.NewNexusServiceProcessor(InternalNexusService.ServiceName)
	sp.MustRegisterOperation(
		InternalNexusService.StartActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(
			startActivityExecutionProcessor{validator: validator},
			chasm.WithInternalCallersOnly(),
		),
	)
	sp.MustRegisterOperation(
		InternalNexusService.TerminateActivityExecution.Name(),
		chasm.NewRegisterableNexusOperationProcessor(
			terminateActivityExecutionProcessor{validator: validator},
			chasm.WithInternalCallersOnly(),
		),
	)
	return sp
}
