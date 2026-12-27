package tenantpriority

import (
	"container/heap"
	"context"
	"strconv"
	"sync"
	"time"

	"github.com/llm-d/llm-d-async/api"
	"github.com/llm-d/llm-d-async/pipeline"
)

const (
	// DefaultPriority applies to queues without a priority label.
	DefaultPriority = 1000
	// DefaultPerQueueBuffer bounds messages buffered per queue in the scheduler.
	DefaultPerQueueBuffer = 4
	// DefaultDrainTimeout bounds how long shutdown waits per buffered message
	// when handing accepted work to draining workers.
	DefaultDrainTimeout = 200 * time.Millisecond
)

type schedPhase uint8

const (
	phaseReserved schedPhase = 0
	phaseOverflow schedPhase = 1
)

func higherPrecedence(phase schedPhase, pri int, otherPhase schedPhase, otherPri int) bool {
	return phase < otherPhase || (phase == otherPhase && pri < otherPri)
}

type msgAndMeta struct {
	ir              *api.InternalRequest
	chMeta          pipeline.RequestChannel
	entry           *queueEntry
	phase           schedPhase
	priority        int
	staticTenant    string
	hasStaticTenant bool
	embellished     bool
	erm             pipeline.EmbelishedRequestMessage
}

type msgRing struct {
	buf         []msgAndMeta
	head, count int
}

func (r *msgRing) push(mm msgAndMeta) {
	r.buf[(r.head+r.count)%len(r.buf)] = mm
	r.count++
}

func (r *msgRing) pushFront(mm msgAndMeta) {
	r.head = (r.head - 1 + len(r.buf)) % len(r.buf)
	r.buf[r.head] = mm
	r.count++
}

func (r *msgRing) pop() msgAndMeta {
	mm := r.buf[r.head]
	r.buf[r.head] = msgAndMeta{} // clear slot for GC
	r.head = (r.head + 1) % len(r.buf)
	r.count--
	return mm
}

func (r *msgRing) drainInto(dst *[]msgAndMeta) {
	for r.count > 0 {
		*dst = append(*dst, r.pop())
	}
	r.head = 0
}

type queueEntry struct {
	ch              pipeline.RequestChannel
	priority        int
	hasStaticPri    bool
	staticTenant    string
	hasStaticTenant bool
	maxBuf          int
	buffered        int
	retired         bool
	retiredCh       chan struct{}
	retireOnce      sync.Once
	unregMu         sync.Mutex
	unregFns        []func()
	notFullCh       chan struct{}
	ringPool        []*msgRing
}

func (q *queueEntry) markRetiredSignal() {
	if q.retiredCh != nil {
		q.retireOnce.Do(func() { close(q.retiredCh) })
	}
}

func (q *queueEntry) addUnreg(fn func()) {
	if fn == nil {
		return
	}
	q.unregMu.Lock()
	q.unregFns = append(q.unregFns, fn)
	q.unregMu.Unlock()
}

func (q *queueEntry) unregisterRetire() {
	q.unregMu.Lock()
	fns := q.unregFns
	q.unregFns = nil
	q.unregMu.Unlock()
	for _, fn := range fns {
		fn()
	}
}

func (q *queueEntry) acquireRing() *msgRing {
	if n := len(q.ringPool); n > 0 {
		r := q.ringPool[n-1]
		q.ringPool[n-1] = nil
		q.ringPool = q.ringPool[:n-1]
		return r
	}
	// +1 slot ensures RequeueFront never overflows after a concurrent Enqueue.
	return &msgRing{buf: make([]msgAndMeta, q.maxBuf+1)}
}

func (q *queueEntry) releaseRing(r *msgRing) {
	r.head = 0
	if len(q.ringPool) < 2 {
		q.ringPool = append(q.ringPool, r)
	}
}

func (q *queueEntry) signalNotFull() {
	select {
	case q.notFullCh <- struct{}{}:
	default:
	}
}

// priorityGroup round-robins across active queues sharing a (phase, priority) in O(1).
// During an active offer, the offered queue remains pinned at ring[head] until
// CommitOffer rotates it to the tail on committed delivery.
type priorityGroup struct {
	priority    int
	readyCnt    int
	inHeap      bool
	heapIdx     int
	byQueue     map[*queueEntry]*msgRing
	ring        []*queueEntry
	head, count int
}

func (g *priorityGroup) growRingIfNeeded() {
	if g.count < len(g.ring) {
		return
	}
	next := make([]*queueEntry, max(len(g.ring)*2, 4))
	for i := range g.count {
		next[i] = g.ring[(g.head+i)%len(g.ring)]
	}
	g.ring, g.head = next, 0
}

func (g *priorityGroup) pushRing(q *queueEntry) {
	g.growRingIfNeeded()
	g.ring[(g.head+g.count)%len(g.ring)] = q
	g.count++
}

func (g *priorityGroup) pushRingFront(q *queueEntry) {
	g.growRingIfNeeded()
	g.head = (g.head - 1 + len(g.ring)) % len(g.ring)
	g.ring[g.head] = q
	g.count++
}

func (g *priorityGroup) popRing() *queueEntry {
	q := g.ring[g.head]
	g.ring[g.head] = nil // clear pointer for GC
	g.head = (g.head + 1) % len(g.ring)
	g.count--
	return q
}

func (g *priorityGroup) removeFromRing(target *queueEntry) {
	if g.count == 0 {
		return
	}
	n := len(g.ring)
	write := 0
	for i := range g.count {
		idx := (g.head + i) % n
		q := g.ring[idx]
		g.ring[idx] = nil
		if q == target {
			continue
		}
		g.ring[(g.head+write)%n] = q
		write++
	}
	g.count = write
}

type priMinHeap []*priorityGroup

func (h priMinHeap) Len() int           { return len(h) }
func (h priMinHeap) Less(i, j int) bool { return h[i].priority < h[j].priority }
func (h priMinHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].heapIdx, h[j].heapIdx = i, j
}
func (h *priMinHeap) Push(x any) {
	g := x.(*priorityGroup)
	g.heapIdx = len(*h)
	*h = append(*h, g)
}
func (h *priMinHeap) Pop() any {
	old := *h
	n := len(old)
	g := old[n-1]
	old[n-1] = nil
	g.heapIdx = -1
	*h = old[:n-1]
	return g
}

// phaseIndex indexes one phase (reserved or overflow) by arbitrary signed integer
// priority with O(1) steady-state Pop and O(log P_active) empty/non-empty transitions.
type phaseIndex struct {
	byPri      map[int]*priorityGroup
	activeHeap priMinHeap
	total      int
}

func (p *phaseIndex) pushHeap(grp *priorityGroup) {
	if !grp.inHeap {
		heap.Push(&p.activeHeap, grp)
		grp.inHeap = true
	}
}

func (p *phaseIndex) removeHeap(grp *priorityGroup) {
	if grp.inHeap {
		heap.Remove(&p.activeHeap, grp.heapIdx)
		grp.inHeap = false
	}
}

func (p *phaseIndex) push(q *queueEntry, pri int, mm msgAndMeta, front bool) {
	grp, ok := p.byPri[pri]
	if !ok {
		grp = &priorityGroup{priority: pri, heapIdx: -1, byQueue: make(map[*queueEntry]*msgRing)}
		p.byPri[pri] = grp
	}
	qr, exists := grp.byQueue[q]
	if !exists {
		qr = q.acquireRing()
		grp.byQueue[q] = qr
		if front {
			grp.pushRingFront(q)
		} else {
			grp.pushRing(q)
		}
	}
	if front {
		qr.pushFront(mm)
	} else {
		qr.push(mm)
	}
	grp.readyCnt++
	p.total++
	p.pushHeap(grp)
}

// tentativePop removes one message from the head queue without rotating that
// queue until CommitOffer confirms handoff completed.
func (p *phaseIndex) tentativePop() (msgAndMeta, *queueEntry, bool) {
	if len(p.activeHeap) == 0 {
		return msgAndMeta{}, nil, false
	}
	grp := p.activeHeap[0]
	q := grp.ring[grp.head]
	qr := grp.byQueue[q]
	mm := qr.pop()
	grp.readyCnt--
	p.total--
	if grp.readyCnt == 0 {
		p.removeHeap(grp)
	}
	return mm, q, true
}

// commitPop rotates q to the tail of its group (when it still holds messages)
// or detaches q and deletes any emptied group.
func (p *phaseIndex) commitPop(pri int, q *queueEntry) {
	grp := p.byPri[pri]
	if grp == nil {
		return
	}
	qr, exists := grp.byQueue[q]
	if !exists {
		if grp.readyCnt == 0 && len(grp.byQueue) == 0 {
			delete(p.byPri, pri)
		}
		return
	}
	grp.popRing()
	if qr.count > 0 {
		grp.pushRing(q)
	} else {
		delete(grp.byQueue, q)
		q.releaseRing(qr)
	}
	if grp.readyCnt == 0 && len(grp.byQueue) == 0 {
		delete(p.byPri, pri)
	}
}

func (p *phaseIndex) popCommit() (msgAndMeta, *queueEntry, bool) {
	mm, q, ok := p.tentativePop()
	if !ok {
		return msgAndMeta{}, nil, false
	}
	p.commitPop(mm.priority, q)
	return mm, q, true
}

func (p *phaseIndex) evictQueue(q *queueEntry, dst *[]msgAndMeta) int {
	removed := 0
	for pri, grp := range p.byPri {
		qr, exists := grp.byQueue[q]
		if !exists {
			continue
		}
		n := qr.count
		qr.drainInto(dst)
		grp.readyCnt -= n
		p.total -= n
		q.buffered -= n
		removed += n
		delete(grp.byQueue, q)
		q.releaseRing(qr)
		grp.removeFromRing(q)
		if grp.readyCnt == 0 {
			p.removeHeap(grp)
			if len(grp.byQueue) == 0 {
				delete(p.byPri, pri)
			}
		}
	}
	return removed
}

func (p *phaseIndex) cleanupEmptyQueue(pri int, q *queueEntry) {
	grp := p.byPri[pri]
	if grp == nil {
		return
	}
	if qr, exists := grp.byQueue[q]; exists && qr.count == 0 {
		delete(grp.byQueue, q)
		q.releaseRing(qr)
		grp.removeFromRing(q)
	}
	if grp.readyCnt == 0 && len(grp.byQueue) == 0 {
		p.removeHeap(grp)
		delete(p.byPri, pri)
	}
}

func (p *phaseIndex) clear(dst *[]msgAndMeta) {
	for pri, grp := range p.byPri {
		for q, qr := range grp.byQueue {
			n := qr.count
			qr.drainInto(dst)
			q.buffered -= n
			delete(grp.byQueue, q)
			q.releaseRing(qr)
		}
		for grp.count > 0 {
			grp.popRing()
		}
		grp.inHeap = false
		grp.heapIdx = -1
		delete(p.byPri, pri)
	}
	for i := range p.activeHeap {
		p.activeHeap[i] = nil
	}
	p.activeHeap = p.activeHeap[:0]
	p.total = 0
}

type poolScheduler struct {
	mu              sync.Mutex
	totalBuffered   int
	priorityLabel   string
	reserved        phaseIndex
	overflow        phaseIndex
	notEmptyCh      chan struct{}
	preemptCh       chan struct{}
	offeredActive   bool
	offeredPhase    schedPhase
	offeredPriority int
	offeredEntry    *queueEntry
	offeredEvicted  bool
}

func newPoolScheduler(priorityLabel string) *poolScheduler {
	return &poolScheduler{
		priorityLabel: priorityLabel,
		reserved:      phaseIndex{byPri: make(map[int]*priorityGroup)},
		overflow:      phaseIndex{byPri: make(map[int]*priorityGroup)},
		notEmptyCh:    make(chan struct{}, 1),
		preemptCh:     make(chan struct{}, 1),
	}
}

func (s *poolScheduler) phaseFor(phase schedPhase) *phaseIndex {
	if phase == phaseReserved {
		return &s.reserved
	}
	return &s.overflow
}

func (s *poolScheduler) drainPreemptLocked() {
	select {
	case <-s.preemptCh:
	default:
	}
}

func isChannelClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// WaitSpace blocks until q has space below maxBuf, q is retired, or ctx cancels.
// Callers wait BEFORE reading from the source channel so cancellation never
// leaves a dequeued message stranded outside the scheduler.
func (s *poolScheduler) WaitSpace(ctx context.Context, q *queueEntry) bool {
	for {
		s.mu.Lock()
		if ctx.Err() != nil || q.retired || isChannelClosed(q.ch.Retired) {
			s.mu.Unlock()
			return false
		}
		if q.buffered < q.maxBuf {
			s.mu.Unlock()
			return true
		}
		s.mu.Unlock()
		select {
		case <-q.notFullCh:
		case <-q.retiredCh:
			return false
		case <-q.ch.Retired:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// Enqueue inserts ir without blocking (caller verified capacity via WaitSpace)
// and wakes either the idle dispatcher or a pending lower-precedence handoff.
// Returns false if q was retired before Enqueue acquired the lock.
func (s *poolScheduler) Enqueue(q *queueEntry, ir *api.InternalRequest) bool {
	s.mu.Lock()
	if q.retired || isChannelClosed(q.ch.Retired) {
		s.mu.Unlock()
		return false
	}
	pri := q.priority
	if !q.hasStaticPri && ir.Labels != nil {
		if raw := ir.Labels[s.priorityLabel]; raw != "" {
			if parsed, err := strconv.Atoi(raw); err == nil {
				pri = parsed
			}
		}
	}
	phase := phaseOverflow
	if ir.GetClassification() == api.ClassificationReserved {
		phase = phaseReserved
	}
	mm := msgAndMeta{
		ir: ir, chMeta: q.ch, entry: q, phase: phase, priority: pri,
		staticTenant: q.staticTenant, hasStaticTenant: q.hasStaticTenant,
	}
	s.phaseFor(phase).push(q, pri, mm, false)
	q.buffered++
	s.totalBuffered++
	if s.totalBuffered == 1 {
		select {
		case s.notEmptyCh <- struct{}{}:
		default:
		}
	}
	if s.offeredActive && higherPrecedence(phase, pri, s.offeredPhase, s.offeredPriority) {
		select {
		case s.preemptCh <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	return true
}

func (s *poolScheduler) tentativePopLocked() (msgAndMeta, *queueEntry, bool) {
	var (
		mm msgAndMeta
		q  *queueEntry
		ok bool
	)
	if s.reserved.total > 0 {
		mm, q, ok = s.reserved.tentativePop()
	} else {
		mm, q, ok = s.overflow.tentativePop()
	}
	if !ok {
		return msgAndMeta{}, nil, false
	}
	q.buffered--
	s.totalBuffered--
	if q.buffered < q.maxBuf {
		q.signalNotFull()
	}
	return mm, q, true
}

// PopOrWait tentatively pops the highest-precedence buffered message without
// rotating its queue until CommitOffer runs, or waits until arrival or cancel.
func (s *poolScheduler) PopOrWait(ctx context.Context) (msgAndMeta, bool) {
	for {
		s.mu.Lock()
		if ctx.Err() != nil {
			s.offeredActive = false
			s.offeredEntry = nil
			s.offeredEvicted = false
			s.drainPreemptLocked()
			s.mu.Unlock()
			return msgAndMeta{}, false
		}
		if s.totalBuffered > 0 {
			mm, q, ok := s.tentativePopLocked()
			if ok {
				s.offeredActive = true
				s.offeredPhase = mm.phase
				s.offeredPriority = mm.priority
				s.offeredEntry = q
				s.offeredEvicted = false
				s.drainPreemptLocked()
				s.mu.Unlock()
				return mm, true
			}
		}
		s.mu.Unlock()
		select {
		case <-s.notEmptyCh:
		case <-ctx.Done():
			return msgAndMeta{}, false
		}
	}
}

// TryPop pops and immediately commits the next buffered message without blocking.
func (s *poolScheduler) TryPop() (msgAndMeta, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.totalBuffered == 0 {
		return msgAndMeta{}, false
	}
	var (
		mm msgAndMeta
		q  *queueEntry
		ok bool
	)
	if s.reserved.total > 0 {
		mm, q, ok = s.reserved.popCommit()
	} else {
		mm, q, ok = s.overflow.popCommit()
	}
	if !ok {
		return msgAndMeta{}, false
	}
	q.buffered--
	s.totalBuffered--
	if q.buffered < q.maxBuf {
		q.signalNotFull()
	}
	return mm, true
}

// CommitOffer confirms the active offer was handed to a worker and rotates its
// queue to the tail of its equal-priority round-robin ring.
func (s *poolScheduler) CommitOffer() {
	s.mu.Lock()
	if s.offeredActive {
		s.phaseFor(s.offeredPhase).commitPop(s.offeredPriority, s.offeredEntry)
		s.offeredActive = false
		s.offeredEntry = nil
		s.offeredEvicted = false
		s.drainPreemptLocked()
	}
	s.mu.Unlock()
}

// RequeueFront restores a preempted or interrupted offer to the front of its
// queue's ring (still pinned at ring[head]) without blocking, preserving FIFO
// and equal-priority round-robin fairness. Returns true if the offer's queue
// was evicted while offered (caller must invoke OnUndelivered).
func (s *poolScheduler) RequeueFront(mm msgAndMeta) bool {
	s.mu.Lock()
	evicted := s.offeredEvicted || mm.entry.retired
	s.offeredActive = false
	s.offeredEntry = nil
	s.offeredEvicted = false
	s.drainPreemptLocked()
	if evicted {
		s.phaseFor(mm.phase).cleanupEmptyQueue(mm.priority, mm.entry)
		s.mu.Unlock()
		return true
	}
	s.phaseFor(mm.phase).push(mm.entry, mm.priority, mm, true)
	mm.entry.buffered++
	s.totalBuffered++
	if s.totalBuffered == 1 {
		select {
		case s.notEmptyCh <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	return false
}

// EvictQueue marks q retired, removes all buffered items owned by q across
// both phases, and signals preemptCh if q holds the active offer.
func (s *poolScheduler) EvictQueue(q *queueEntry) []msgAndMeta {
	s.mu.Lock()
	q.retired = true
	var evicted []msgAndMeta
	removed := s.reserved.evictQueue(q, &evicted)
	removed += s.overflow.evictQueue(q, &evicted)
	s.totalBuffered -= removed
	if s.offeredActive && s.offeredEntry == q {
		s.offeredEvicted = true
		select {
		case s.preemptCh <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
	return evicted
}

// ClearAll drains and returns all buffered messages after a drain timeout expires.
func (s *poolScheduler) ClearAll() []msgAndMeta {
	s.mu.Lock()
	var dropped []msgAndMeta
	if s.totalBuffered > 0 {
		dropped = make([]msgAndMeta, 0, s.totalBuffered)
	}
	s.reserved.clear(&dropped)
	s.overflow.clear(&dropped)
	s.totalBuffered = 0
	s.offeredActive = false
	s.offeredEntry = nil
	s.offeredEvicted = false
	s.drainPreemptLocked()
	s.mu.Unlock()
	return dropped
}

func (s *poolScheduler) PreemptCh() <-chan struct{} { return s.preemptCh }

// Buffered returns the current buffered message count (for deterministic tests).
func (s *poolScheduler) Buffered() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.totalBuffered
}

// OfferedPrecedence returns the active unhanded offer's (phase, priority, active).
func (s *poolScheduler) OfferedPrecedence() (schedPhase, int, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.offeredPhase, s.offeredPriority, s.offeredActive
}
