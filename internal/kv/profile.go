package kv

const (
	// MaxKeySize is the maximum key length in bytes.
	MaxKeySize = 1024

	// MaxValueSize is the maximum value or CAS expected-value length.
	MaxValueSize = 65536

	// MaxCommandSize is the absolute encoded command size limit.
	MaxCommandSize = 135168
)

// MaxResultSize is the absolute encoded completed-result limits block
const MaxResultSize = 66560

// RejectionCode identifies a deterministic command rejection.
type RejectionCode string

const (
	// CodeInvalidArgument identifies malformed or invalid command fields.
	CodeInvalidArgument RejectionCode = "INVALID_ARGUMENT"

	// CodeCommandTooLarge identifies an oversize encoded command.
	CodeCommandTooLarge RejectionCode = "COMMAND_TOO_LARGE"

	// CodeRequestIDConflict identifies reuse of a request identity.
	CodeRequestIDConflict RejectionCode = "REQUEST_ID_CONFLICT"

	// CodeStaleRequest identifies a request older than the retained request.
	CodeStaleRequest RejectionCode = "STALE_REQUEST"

	// CodeOutOfSequence identifies a skipped request number.
	CodeOutOfSequence RejectionCode = "OUT_OF_SEQUENCE"

	// CodeSessionCapacityExceeded identifies exhausted session capacity.
	CodeSessionCapacityExceeded RejectionCode = "SESSION_CAPACITY_EXCEEDED"

	// CodeResourceLimitExceeded identifies a deterministic KV limit violation
	CodeResourceLimitExceeded RejectionCode = "RESOURCE_LIMIT_EXCEEDED"
)

// Rejection describes a deterministic rejection.
// An empty Code means no rejection. Rejection does not implement error.
type Rejection struct {
	Code RejectionCode
}

const (
	// MaxSessions is the fixed profile 1 session capacity.
	MaxSessions = 1024

	// MaxEntries is the fixed profile 1 live-key capacity.
	MaxEntries = 65536

	// MaxKVBytes bounds the logical bytes of stored keys and values.
	MaxKVBytes uint64 = 64 * 1024 * 1024
)
