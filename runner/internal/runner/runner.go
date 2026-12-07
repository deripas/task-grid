// Package runner - the core: the session with a node, credit, execution of attempts, delivery of results, drain.
//
// The outside world is reached through ports (ports.go): Nodes, Handler and Blobs; implementations live in
// the adapters internal/node, internal/handler and internal/blob.
package runner

import (
	"context"
	crand "crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"slices"
	"sync"
	"time"

	"github.com/deripas/task-grid/runner/internal/domain"
)

const callTimeout = 10 * time.Second

// maxRefusals - nodes in a row that refused the session for the node to avoid: then any node will do (one node left).
const maxRefusals = 3

// ErrDrainTimeout - the work was not finished within DrainTimeout: attempts in progress are abandoned,
// their results are not delivered.
var ErrDrainTimeout = errors.New("drain timeout: work in progress abandoned")

// errDraining - the runner stops: no new session.
var errDraining = errors.New("draining")

// maxRetryShift - the pause between the tries of a result stops doubling after this many failures (no overflow).
const maxRetryShift = 16

// Config - settings of the core (see README).
type Config struct {
	WorkerID  string // stable name of the instance (pod name)
	Kind      string // kind of tasks the handler executes
	Capacity  int    // attempts the handler runs at once, until their results are delivered
	InlineMax int    // bytes; a larger answer goes to blob storage; 0 - every answer does
	// pause after the first failed try of a result; doubled after each next failure up to RetryMaxInterval, with jitter
	RetryInterval    time.Duration
	RetryMaxInterval time.Duration
	BlobTimeout      time.Duration // limit of putting one answer into blob storage
	DrainTimeout     time.Duration
}

// Runner keeps one session with a node of the cluster, grants it credit for its free slots, calls the handler and
// delivers results.
//
//   - Node: any node of the cluster - a random address of NODE_ADDRESS on each connect; the pool of the kind is one for
//     the cluster, the node only relays the attempts.
//   - Session: one Connect stream; closed by the node or broken - reconnect to a random node (at once after a normal
//     close of a session older than a second, otherwise after a pause). Hello carries the instance id of the process:
//     the same in every session, so attempts in progress survive a reconnect.
//   - Move: the node asks the runner to go elsewhere (balance of the sessions over the nodes) and closes the stream;
//     the runner connects at once to a random node with Hello.AvoidNode - the node to avoid refuses with a Move of its
//     own; after maxRefusals refusals in a row any node will do. The attempts in progress stay with the process.
//   - Credit: an absolute limit of the attempt numbers of the session - received plus the free slots; unused credit
//     plus attempts holding a slot <= Capacity. An attempt holds its slot until its result is delivered (or given up),
//     so the results waiting for a node that does not take them are at most Capacity: memory stays bounded and the
//     runner takes no new work meanwhile. An attempt without a free slot is not executed: NOT_STARTED.
//   - Bounds of an attempt, from the node, measured from receipt by the monotonic clock: the handler is not called
//     later than StartWithin (NOT_STARTED), the call is cut after RunWithin. The node gives the attempt to another
//     runner only after them, so an attempt never runs twice at the same time; keepalive bounds the way of an
//     attempt to the runner (a connection without an answer to a ping is closed, what comes after is dropped).
//   - An answer above InlineMax is put into blob storage within the slot of the attempt, at most BlobTimeout; the
//     result carries the reference. No storage - FAILED, the storage fails or is too slow - RETRY.
//   - A result goes to the node of the session; failed - the next tries go to random nodes (any node finds the task
//     by the meta), after a pause that doubles from RetryInterval up to RetryMaxInterval, with jitter. Repeated until
//     OK; rejected by the node (INVALID_ARGUMENT) - given up.
//   - Clients of the nodes are kept per address; an address gone from NODE_ADDRESS is closed at the next resolve,
//     unless the session is still with it.
//   - Drain (cancellation of the context of Run): no more credit, half-close of the stream; attempts in progress
//     are finished and delivered, the node closes the stream; after DrainTimeout everything is abandoned.
type Runner struct {
	cfg        Config
	log        *slog.Logger
	nodes      Nodes
	handler    Handler
	blobs      Blobs // nil - no blob storage: answers above InlineMax fail
	instanceID string
	now        func() time.Time // monotonic clock of the bounds of attempts; replaced in tests

	mu       sync.Mutex      // clients, the session, the slots
	clients  map[string]Node // address -> client, while the address resolves or the session is with it
	current  *session        // nil - no session open
	running  int             // attempts holding a slot
	draining bool
	drainCh  chan struct{}

	pending sync.WaitGroup // attempts in progress and delivery of results

	hard context.Context // cancelled when everything is abandoned
	stop context.CancelFunc
}

// session - the session with a node; received is under Runner.mu.
type session struct {
	address  string
	node     Node
	conn     Session
	opened   time.Time
	cancel   context.CancelFunc
	wake     chan struct{} // there is new credit to send
	drain    chan struct{} // closed when the runner drains
	received int64         // attempts received: the numbers of the session
}

// New creates a runner; blobs is nil when no blob storage is configured.
func New(cfg Config, nodes Nodes, handler Handler, blobs Blobs, log *slog.Logger) *Runner {
	s := &Runner{
		cfg:        cfg,
		log:        log,
		nodes:      nodes,
		handler:    handler,
		blobs:      blobs,
		instanceID: crand.Text(),
		now:        time.Now,
		clients:    map[string]Node{},
		drainCh:    make(chan struct{}),
	}
	s.hard, s.stop = context.WithCancel(context.Background())
	return s
}

// Run works until ctx is cancelled (SIGTERM), then drains and returns.
// ErrDrainTimeout - the drain did not fit into DrainTimeout.
func (s *Runner) Run(ctx context.Context) error {
	keepDone := make(chan struct{})
	go func() {
		defer close(keepDone)
		s.keep()
	}()
	<-ctx.Done()
	err := s.drainAndWait(keepDone)
	s.mu.Lock()
	for _, n := range s.clients {
		_ = n.Close()
	}
	s.mu.Unlock()
	return err
}

// Close abandons all work.
func (s *Runner) Close() {
	s.stop()
}

// keep holds a session with a node until the drain.
func (s *Runner) keep() {
	avoid := ""
	refusals := 0
	for {
		sess, err := s.open(avoid)
		if errors.Is(err, errDraining) {
			return
		}
		delay := time.Duration(0)
		if err != nil {
			s.log.Warn("connect failed", "err", err)
			delay = backoff()
		} else {
			err = s.read(sess)
			if s.isDraining() {
				s.log.Info("session closed", "node", sess.address, "err", err)
				return
			}
			var moved *MovedError
			switch {
			case errors.As(err, &moved) && avoid != "" && moved.Node == avoid:
				// the node to avoid again: another random node, or any after a few
				s.log.Info("session refused by the node to avoid", "node", sess.address, "node_id", avoid)
				if refusals++; refusals >= maxRefusals {
					s.log.Info("node to avoid refused too often, any node now", "avoid", avoid, "refusals", refusals)
					avoid, refusals = "", 0
				}
			case errors.As(err, &moved):
				s.log.Info("session moves away", "node", sess.address, "node_id", moved.Node)
				avoid, refusals = moved.Node, 0
			default:
				s.log.Info("session closed", "node", sess.address, "err", err)
				avoid, refusals = "", 0
				// OK - superseded or node stopping: reconnect at once, unless the session lived less than a second
				if err != nil || time.Since(sess.opened) < time.Second {
					delay = backoff()
				}
			}
		}
		if !s.sleep(delay) {
			return
		}
	}
}

// open opens a session with a random node and starts sending credit; avoid - the id of a node that is to refuse it.
func (s *Runner) open(avoid string) (*session, error) {
	if s.isDraining() {
		return nil, errDraining
	}
	address, n, err := s.random()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(s.hard)
	conn, err := n.Open(ctx, Hello{
		WorkerID:   s.cfg.WorkerID,
		InstanceID: s.instanceID,
		Kind:       s.cfg.Kind,
		Capacity:   s.cfg.Capacity,
		AvoidNode:  avoid,
	})
	if err != nil {
		cancel()
		return nil, fmt.Errorf("node %s: %w", address, err)
	}
	sess := &session{
		address: address,
		node:    n,
		conn:    conn,
		opened:  time.Now(),
		cancel:  cancel,
		wake:    make(chan struct{}, 1),
		drain:   make(chan struct{}),
	}
	s.mu.Lock()
	// the drain takes the session under mu: a session opened after it would get no half-close
	if s.draining {
		s.mu.Unlock()
		cancel()
		return nil, errDraining
	}
	s.current = sess
	running := s.running
	s.mu.Unlock()
	wake(sess)

	go s.sendCredit(ctx, sess)
	s.log.Info("session open", "node", address, "worker_id", s.cfg.WorkerID, "instance_id", s.instanceID,
		"kind", s.cfg.Kind, "capacity", s.cfg.Capacity, "running", running, "avoid", avoid)
	return sess, nil
}

// read takes the attempts of the node while the session is open; nil - the node closed it normally.
func (s *Runner) read(sess *session) error {
	var err error
	for {
		var a domain.Attempt
		if a, err = sess.conn.Recv(); err != nil {
			break
		}
		s.accept(sess, a)
	}
	s.mu.Lock()
	if s.current == sess {
		s.current = nil
	}
	s.mu.Unlock()
	sess.cancel()
	if errors.Is(err, io.EOF) {
		return nil
	}
	return err
}

// sendCredit sends the latest credit of the session; values are absolute, intermediate ones may be skipped. On drain
// it half-closes the stream: Send and CloseSend stay in one goroutine.
func (s *Runner) sendCredit(ctx context.Context, sess *session) {
	var sent int64
	for {
		select {
		case <-ctx.Done():
			return
		case <-sess.drain:
			if err := sess.conn.Drain(); err != nil {
				s.log.Warn("half-close failed", "node", sess.address, "err", err)
				sess.cancel()
			}
			return
		case <-sess.wake:
		}
		s.mu.Lock()
		limit := sess.received + int64(s.cfg.Capacity-s.running)
		draining := s.draining
		s.mu.Unlock()
		if draining || limit <= sent {
			continue
		}
		if err := sess.conn.SendCredit(limit); err != nil {
			s.log.Warn("credit not sent", "node", sess.address, "err", err)
			sess.cancel()
			return
		}
		sent = limit
	}
}

// accept - an attempt from the node: a free slot - executed, none (beyond the credit) - NOT_STARTED without a call.
func (s *Runner) accept(sess *session, a domain.Attempt) {
	received := s.now()
	s.mu.Lock()
	sess.received++
	ok := s.running < s.cfg.Capacity
	if ok {
		s.running++
	}
	s.mu.Unlock()
	s.pending.Add(1)
	if !ok {
		s.log.Warn("attempt beyond credit", "task", a.TaskID, "attempt", a.Number)
		go func() {
			defer s.pending.Done()
			s.complete(domain.Completion{
				TaskID:  a.TaskID,
				Attempt: a.Number,
				Meta:    a.Meta,
				Result:  domain.Result{Status: domain.NotStarted, Error: "attempt beyond the credit of the runner"},
			})
		}()
		return
	}
	go s.run(a, received)
}

// run executes an attempt and delivers its result: the slot is free only then, so undelivered results are bounded by
// Capacity.
func (s *Runner) run(a domain.Attempt, received time.Time) {
	defer s.pending.Done()
	started := time.Now()
	res := s.call(a, received)
	s.log.Debug("attempt finished", "task", a.TaskID, "attempt", a.Number, "status", res.Status,
		"ms", time.Since(started).Milliseconds(), "bytes", len(res.Body), "blob", res.Blob != nil)
	s.complete(domain.Completion{TaskID: a.TaskID, Attempt: a.Number, Meta: a.Meta, Result: res})
	s.mu.Lock()
	s.running--
	current := s.current
	s.mu.Unlock()
	if current != nil {
		wake(current)
	}
}

// call calls the handler within the bounds of the attempt; the answer above InlineMax goes to blob storage.
func (s *Runner) call(a domain.Attempt, received time.Time) domain.Result {
	if late := s.now().Sub(received); a.StartWithin > 0 && late > a.StartWithin {
		s.log.Warn("attempt not started in time", "task", a.TaskID, "attempt", a.Number, "late", late,
			"start_within", a.StartWithin)
		return domain.Result{Status: domain.NotStarted, Error: fmt.Sprintf("not started within %v after receipt", a.StartWithin)}
	}
	ctx, cancel := s.hard, context.CancelFunc(func() {})
	if a.RunWithin > 0 {
		ctx, cancel = context.WithTimeout(s.hard, a.RunWithin)
	}
	res := s.handler.Call(ctx, a)
	cancel()
	return s.offload(a, res)
}

// offload puts an answer above InlineMax (with InlineMax 0 - every answer) into blob storage: the result carries
// the reference instead of the body.
func (s *Runner) offload(a domain.Attempt, res domain.Result) domain.Result {
	if res.Status != domain.Done || (s.cfg.InlineMax > 0 && len(res.Body) <= s.cfg.InlineMax) {
		return res
	}
	if s.blobs == nil {
		return domain.Result{
			Status: domain.Failed,
			Error:  fmt.Sprintf("answer of %d bytes above the inline limit %d, no blob storage", len(res.Body), s.cfg.InlineMax),
		}
	}
	ctx, cancel := context.WithTimeout(s.hard, s.cfg.BlobTimeout)
	ref, err := s.blobs.Put(ctx, a.TaskID, res.Body)
	cancel()
	if err != nil {
		s.log.Warn("blob not stored", "task", a.TaskID, "attempt", a.Number, "bytes", len(res.Body), "err", err)
		return domain.Result{Status: domain.Retry, Error: "blob storage: " + err.Error()}
	}
	return domain.Result{Status: domain.Done, Blob: &ref}
}

// complete delivers a result until OK; ErrRejected - it will never be accepted, no point in repeating.
func (s *Runner) complete(c domain.Completion) {
	for try := 1; ; try++ {
		n, err := s.target(try)
		if err == nil {
			ctx, cancel := context.WithTimeout(s.hard, callTimeout)
			err = n.Complete(ctx, s.cfg.WorkerID, c)
			cancel()
		}
		switch {
		case err == nil:
			return
		case errors.Is(err, ErrRejected):
			s.log.Error("result rejected", "task", c.TaskID, "attempt", c.Attempt, "status", c.Status, "err", err)
			return
		case s.hard.Err() != nil:
			s.log.Error("result lost on shutdown", "task", c.TaskID, "attempt", c.Attempt, "status", c.Status)
			return
		}
		pause := s.retryPause(try)
		s.log.Warn("complete failed", "task", c.TaskID, "try", try, "pause", pause, "err", err)
		select {
		case <-time.After(pause):
		case <-s.hard.Done():
		}
	}
}

// retryPause - the pause after the failed try number try: RetryInterval doubled after each failure up to
// RetryMaxInterval, a random value in its upper half (jitter spreads the tries of many runners after an outage).
func (s *Runner) retryPause(try int) time.Duration {
	d := s.cfg.RetryMaxInterval
	// compared before the shift: RetryInterval<<shift may overflow, d>>shift never does
	if shift := min(try-1, maxRetryShift); s.cfg.RetryInterval <= d>>shift {
		d = s.cfg.RetryInterval << shift
	}
	return d/2 + rand.N(d/2+1)
}

// target - the node for a try of delivering a result: the node of the session first, a random node after a failure
// or without a session.
func (s *Runner) target(try int) (Node, error) {
	s.mu.Lock()
	current := s.current
	s.mu.Unlock()
	if try == 1 && current != nil {
		return current.node, nil
	}
	_, n, err := s.random()
	return n, err
}

// random - a client of a random node behind the address now. Clients of the addresses that are gone are closed, but
// the one of the session: it lives until the session ends. A delivery in flight on a closed client fails and is
// tried again elsewhere.
func (s *Runner) random() (string, Node, error) {
	ctx, cancel := context.WithTimeout(s.hard, callTimeout)
	addrs, err := s.nodes.Resolve(ctx)
	cancel()
	if err != nil {
		return "", nil, fmt.Errorf("nodes not resolved: %w", err)
	}
	if len(addrs) == 0 {
		return "", nil, errors.New("no nodes behind the address")
	}
	address := addrs[rand.N(len(addrs))]
	s.mu.Lock()
	defer s.mu.Unlock()
	s.evict(addrs)
	if n, ok := s.clients[address]; ok {
		return address, n, nil
	}
	n, err := s.nodes.Dial(address)
	if err != nil {
		return "", nil, fmt.Errorf("node %s: %w", address, err)
	}
	s.clients[address] = n
	return address, n, nil
}

// evict closes the clients of the addresses not in addrs, but the one of the session; under mu.
func (s *Runner) evict(addrs []string) {
	for address, n := range s.clients {
		if slices.Contains(addrs, address) || (s.current != nil && s.current.address == address) {
			continue
		}
		delete(s.clients, address)
		if err := n.Close(); err != nil {
			s.log.Debug("client of a node gone not closed", "node", address, "err", err)
		}
		s.log.Info("node gone from the address, client closed", "node", address)
	}
}

// drainAndWait stops granting credit and half-closes the session; waits until the node closes it and the results
// are delivered, at most DrainTimeout.
func (s *Runner) drainAndWait(keepDone <-chan struct{}) error {
	s.mu.Lock()
	s.draining = true
	if s.current != nil {
		close(s.current.drain)
	}
	s.log.Info("draining", "running", s.running, "session", s.current != nil)
	s.mu.Unlock()
	close(s.drainCh)

	deadline := time.NewTimer(s.cfg.DrainTimeout)
	defer deadline.Stop()
	// attempts arrive only while the session is open: pending is waited for after it is over
	select {
	case <-keepDone:
	case <-deadline.C:
		return s.abandon(keepDone)
	}
	pendingDone := make(chan struct{})
	go func() {
		s.pending.Wait()
		close(pendingDone)
	}()
	select {
	case <-pendingDone:
		s.log.Info("drained")
		return nil
	case <-deadline.C:
		return s.abandon(keepDone)
	}
}

func (s *Runner) abandon(keepDone <-chan struct{}) error {
	s.mu.Lock()
	s.log.Error("drain timeout, abandoning work", "running", s.running)
	s.mu.Unlock()
	s.stop()
	<-keepDone
	s.pending.Wait()
	return ErrDrainTimeout
}

func (s *Runner) isDraining() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// sleep pauses before a reconnect; false - the runner drains, do not reconnect.
func (s *Runner) sleep(d time.Duration) bool {
	select {
	case <-time.After(d):
		return !s.isDraining()
	case <-s.drainCh:
		return false
	}
}

// wake wakes the credit sender of the session; does not block.
func wake(sess *session) {
	select {
	case sess.wake <- struct{}{}:
	default:
	}
}

func backoff() time.Duration {
	return 500*time.Millisecond + rand.N(500*time.Millisecond)
}
