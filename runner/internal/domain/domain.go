// Package domain - types of the runner without protocols: an attempt from the node, the result of the handler call
// and the completion sent back. The protocol of the node is known only to the node adapter, the protocol of the
// handler - only to the handler adapter.
package domain

import "time"

// Status - how an attempt ended.
type Status int

const (
	// Done - the handler answered; Result.Body is the answer. Domain errors (HTTP 404) are Done too.
	Done Status = iota + 1
	// Failed - final, a retry will not help.
	Failed
	// Retry - technical failure: the attempt counts, the task is retried.
	Retry
	// NotStarted - the handler was not called (too late after receipt, no free slot): the attempt does not count,
	// the node gives it to a runner again.
	NotStarted
)

func (s Status) String() string {
	switch s {
	case Done:
		return "DONE"
	case Failed:
		return "FAILED"
	case Retry:
		return "RETRY"
	case NotStarted:
		return "NOT_STARTED"
	}
	return "UNKNOWN"
}

// Attempt - one execution of a task, as sent by the node. The node gives the attempt to another runner only when it
// surely does not run here any more: the bounds are durations from receipt, measured by the monotonic clock of the
// runner (its wall clock is not used); zero - no bound.
type Attempt struct {
	TaskID      string
	Number      int               // attempt number of the task, from 1
	Meta        map[string]string // whole task meta
	Payload     []byte            // input of the handler as is
	StartWithin time.Duration     // the handler is not called later than this after receipt: NotStarted instead
	RunWithin   time.Duration     // the handler call is cut after this
}

// Result - outcome of a handler call.
type Result struct {
	Status Status
	Body   []byte   // Done: answer of the handler as is; nil when it is in Blob
	Blob   *BlobRef // Done: the answer put into blob storage instead of Body
	Error  string   // not Done: description of the failure
}

// BlobRef - an answer of the handler in blob storage.
type BlobRef struct {
	Location string // address of the object, s3://<bucket>/<key>
	Size     int64  // bytes of the answer, before encoding
	Sha256   string // of the answer before encoding, lowercase hex
	Encoding string // of the stored object: "zstd"; empty - stored as is
}

// Completion - result of an attempt for the node.
type Completion struct {
	TaskID  string
	Attempt int
	Meta    map[string]string // of the attempt, sent back: the node finds the task by it
	Result
}
