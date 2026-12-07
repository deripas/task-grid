package runner

import (
	"context"
	"errors"

	"github.com/deripas/task-grid/runner/internal/domain"
)

// ErrRejected - the node rejected the request itself: repeating it gives the same answer.
var ErrRejected = errors.New("request rejected")

// MovedError - the node asks the runner to connect to another node (balance, or the node is the one to avoid);
// the node closes the session after it.
type MovedError struct {
	Node string // id of the node, for Hello.AvoidNode
}

func (e *MovedError) Error() string {
	return "moved away from node " + e.Node
}

// Nodes - port to the task-grid nodes behind one address (a DNS name of all the nodes of a cluster).
// Implementation - internal/node.
type Nodes interface {
	// Resolve - addresses (host:port) of the nodes now, each node once.
	Resolve(ctx context.Context) ([]string, error)
	// Dial - a client of the node at the address; the connection is established lazily.
	Dial(address string) (Node, error)
}

// Node - port to one task-grid node.
type Node interface {
	// Open opens a session: attempts from the node, credit to the node. Cancelling ctx breaks the session.
	Open(ctx context.Context, h Hello) (Session, error)
	// Complete sends the result of an attempt. ErrRejected - it will never be accepted.
	Complete(ctx context.Context, workerID string, c domain.Completion) error
	// Close closes the connection.
	Close() error
}

// Session - an open session with the node. Recv runs in one goroutine, SendCredit and Drain in another.
type Session interface {
	// Recv - the next attempt; io.EOF - the node closed the session normally; *MovedError - the node asks the runner
	// to go to another node.
	Recv() (domain.Attempt, error)
	// SendCredit - the node may send attempts with session numbers up to limit. Values are absolute.
	SendCredit(limit int64) error
	// Drain - no more attempts wanted (half-close); the node closes the session after the results of the
	// attempts in progress.
	Drain() error
}

// Hello - who connects to the node.
type Hello struct {
	WorkerID   string
	InstanceID string // random, new on each start of the process: the node sees a restart that lost the attempts
	AvoidNode  string // id of a node the runner moved away from: that node refuses the session; empty - any
	Kind       string
	Capacity   int
}

// Handler - port to the handler: execute an attempt. Implementation - internal/handler.
type Handler interface {
	Call(ctx context.Context, a domain.Attempt) domain.Result
}

// Blobs - port to blob storage for answers above the inline limit. Implementation - internal/blob.
type Blobs interface {
	// Put stores the answer of an attempt of the task under a new key and returns the reference to it.
	Put(ctx context.Context, taskID string, data []byte) (domain.BlobRef, error)
}
