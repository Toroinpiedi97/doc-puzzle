package pipeline

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	pb "doc-puzzle/gen/puzzle/v1"
)

type PipelineError struct {
	Stage     string
	Kind      pb.ErrorKind
	Code      string
	Message   string
	Retryable bool
	Err       error
}

func (e *PipelineError) Error() string {
	return fmt.Sprintf("[%s:%s] %s (retryable=%v)", e.Stage, e.Code, e.Message, e.Retryable)
}

func (e *PipelineError) Unwrap() error { return e.Err }

// FromDomainError derives retryability deterministically from ErrorKind.
func FromDomainError(stage string, de *pb.DomainError) *PipelineError {
	retryable := de.Kind == pb.ErrorKind_ERROR_KIND_TRANSIENT
	return &PipelineError{
		Stage:     stage,
		Kind:      de.Kind,
		Code:      de.Code,
		Message:   de.Message,
		Retryable: retryable,
	}
}

// ClassifyGRPCError maps gRPC transport status codes. ResourceExhausted is NOT retryable.
func ClassifyGRPCError(stage string, err error) *PipelineError {
	st, ok := status.FromError(err)
	if !ok {
		return &PipelineError{
			Stage:     stage,
			Kind:      pb.ErrorKind_ERROR_KIND_INTERNAL,
			Code:      "UNKNOWN_TRANSPORT",
			Message:   "Errore di trasporto interno",
			Retryable: false,
			Err:       err,
		}
	}

	if st.Code() == codes.Canceled && strings.Contains(st.Message(), "client connection is closing") {
		return &PipelineError{
			Stage:     stage,
			Kind:      pb.ErrorKind_ERROR_KIND_TRANSIENT,
			Code:      "TRANSPORT_CLOSING",
			Message:   st.Message(),
			Retryable: true,
			Err:       err,
		}
	}

	retryable := st.Code() == codes.Unavailable || st.Code() == codes.DeadlineExceeded
	kind := pb.ErrorKind_ERROR_KIND_INTERNAL
	if retryable {
		kind = pb.ErrorKind_ERROR_KIND_TRANSIENT
	}

	return &PipelineError{
		Stage:     stage,
		Kind:      kind,
		Code:      st.Code().String(),
		Message:   st.Message(),
		Retryable: retryable,
		Err:       err,
	}
}

func IsConnClosing(err error) bool {
	var pe *PipelineError
	if errors.As(err, &pe) && pe.Code == "TRANSPORT_CLOSING" {
		return true
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Canceled && strings.Contains(st.Message(), "client connection is closing")
}

func IsRetryable(err error) bool {
	var pe *PipelineError
	if errors.As(err, &pe) {
		return pe.Retryable
	}
	return false
}

func IsDeadlineExceeded(err error) bool {
	var pe *PipelineError
	if errors.As(err, &pe) && pe.Code == codes.DeadlineExceeded.String() {
		return true
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.DeadlineExceeded
}

func IsUnavailable(err error) bool {
	var pe *PipelineError
	if errors.As(err, &pe) && pe.Code == codes.Unavailable.String() {
		return true
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.Unavailable
}

// HTTPStatus maps PipelineError to deterministic HTTP status codes for Sync /v1/extract.
func HTTPStatus(err error) int {
	var pe *PipelineError
	if !errors.As(err, &pe) {
		return http.StatusInternalServerError
	}

	switch pe.Code {
	case "INGEST_UNSUPPORTED_MIME", "BLOCK_UNSUPPORTED_MIME":
		return http.StatusUnsupportedMediaType
	case "BLOCK_NOT_FOUND":
		return http.StatusNotFound
	case "QUEUE_FULL":
		return http.StatusServiceUnavailable
	case "JOB_TIMEOUT":
		return http.StatusGatewayTimeout
	case "JOB_CANCELED":
		return 499
	}

	switch pe.Kind {
	case pb.ErrorKind_ERROR_KIND_LIMIT_EXCEEDED:
		return http.StatusRequestEntityTooLarge
	case pb.ErrorKind_ERROR_KIND_INVALID_FILE, pb.ErrorKind_ERROR_KIND_EXTRACTION_SCHEMA:
		return http.StatusUnprocessableEntity
	case pb.ErrorKind_ERROR_KIND_SECURITY:
		return http.StatusBadRequest
	case pb.ErrorKind_ERROR_KIND_TRANSIENT:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}
