package pilot

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

// edgeID is the internal allocation-edge key.

type engineState struct {
	slots       map[string]*Slot
	slotOrder   []string // first-seen slot order
	orders      map[string]*Order
	orderOrder  []string // business ID input order (first appearance)
	confirmed   map[edgeID]int
	confirmedBy map[edgeID]string
}

func newEngineState() *engineState {
	return &engineState{
		slots:       map[string]*Slot{},
		orders:      map[string]*Order{},
		confirmed:   map[edgeID]int{},
		confirmedBy: map[edgeID]string{},
	}
}

func (st *engineState) clone() *engineState {
	c := newEngineState()
	c.slotOrder = append([]string(nil), st.slotOrder...)
	c.orderOrder = append([]string(nil), st.orderOrder...)
	for id, s := range st.slots {
		sc := *s
		c.slots[id] = &sc
	}
	for id, o := range st.orders {
		oc := *o
		oc.Compatible = append([]string(nil), o.Compatible...)
		if o.Cost != nil {
			oc.Cost = make(map[string]int, len(o.Cost))
			for k, v := range o.Cost {
				oc.Cost[k] = v
			}
		}
		c.orders[id] = &oc
	}
	for k, v := range st.confirmed {
		c.confirmed[k] = v
	}
	for k, v := range st.confirmedBy {
		c.confirmedBy[k] = v
	}
	return c
}

// cachedGroup is the reused canonical solution for one component key.
type cachedGroup struct {
	info      GroupInfo
	sol       *GroupSolution
	tempBatch string
}

// Engine is the concurrency-safe service core. All mutating operations are
// serialized; a failed batch never mutates the committed state.
type Engine struct {
	mu sync.Mutex

	st *engineState

	batchSeq int
	version  int64
	batches  []BatchRecord
	batchIdx map[string]int

	temp  map[edgeID]int // committed temporary flows, merged across groups
	comps []GroupInfo    // current group descriptors, deterministically sorted
	cache map[string]*cachedGroup
}

// NewEngine creates an empty engine (no slots/orders).
func NewEngine() *Engine {
	return &Engine{
		st:       newEngineState(),
		batchIdx: map[string]int{},
		temp:     map[edgeID]int{},
		cache:    map[string]*cachedGroup{},
	}
}

// Reset replaces the whole catalog with an InitialDoc (the sample format)
// and commits it as the first batch.
func (e *Engine) Reset(doc InitialDoc) (*BatchRecord, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	st := newEngineState()
	for id, cap := range doc.Capacity {
		if id == "" {
			return nil, &ValidationError{Reasons: []string{"capacity map contains empty slot id"}}
		}
		st.slots[id] = &Slot{ID: id, Capacity: cap}
	}
	for _, s := range doc.Slots {
		if s.ID == "" {
			return nil, &ValidationError{Reasons: []string{"slot with empty id"}}
		}
		st.slots[s.ID] = &Slot{ID: s.ID, Capacity: s.Capacity}
	}
	st.slotOrder = sortedKeys(st.slots)

	for i, in := range doc.Orders {
		o := inputToOrder(in, i)
		if reasons := validateOrderDef(o, st); len(reasons) > 0 {
			return nil, &ValidationError{Reasons: reasons}
		}
		st.orders[o.ID] = o
		st.orderOrder = append(st.orderOrder, o.ID)
	}
	if reasons := validateConfirmedCapacity(st); len(reasons) > 0 {
		return nil, &ValidationError{Reasons: reasons}
	}

	bid := doc.BatchID
	if bid == "" {
		bid = "B0001"
	}

	// Reset is a full replacement: history, sequence and caches are wiped,
	// so the load batch may reuse the canonical first batch ID.
	e.st = st
	e.batchSeq = 1
	e.version = 1
	e.batches = nil
	e.batchIdx = map[string]int{bid: 0}
	e.temp = map[edgeID]int{}
	e.cache = map[string]*cachedGroup{}
	e.comps = nil

	comps := e.st.componentsFrom(allOrderRoots(e.st))
	e.storeAll(comps, bid)
	e.comps = infosOf(comps)
	e.rebuildTemp()

	changes := diffPortions(nil, nil, e.st.confirmed, e.temp)
	traversals := e.buildTraversals(comps, changes)
	rec := e.buildRecord(1, bid, "load", doc.Note, []Op{}, changes, traversals)
	e.batches = append(e.batches, *rec)
	return rec, nil
}

// Apply validates and commits one atomic batch.
func (e *Engine) Apply(req BatchRequest) (*BatchRecord, error) {
	e.mu.Lock()
	defer e.mu.Unlock()

	if len(req.Ops) == 0 {
		return nil, &ValidationError{Reasons: []string{"batch must contain at least one operation"}}
	}
	ops := make([]Op, len(req.Ops))
	copy(ops, req.Ops)
	for i := range ops {
		if err := ops[i].Normalize(); err != nil {
			return nil, &ValidationError{Reasons: []string{err.Error()}}
		}
	}

	nextSeq := e.batchSeq + 1
	bid := req.BatchID
	if bid == "" {
		bid = fmt.Sprintf("B%04d", nextSeq)
	}
	if _, dup := e.batchIdx[bid]; dup {
		return nil, &ConflictError{BatchID: bid}
	}

	cand := e.st.clone()
	beforeTemp := cloneEdgeInt(e.temp)
	beforeConf := cloneEdgeInt(e.st.confirmed)
	confirmAdd := map[edgeID]int{}
	touchedConf := map[edgeID]bool{}

	var reasons []string
	for i := range ops {
		rs := e.applyOp(cand, &ops[i], bid, confirmAdd, touchedConf)
		reasons = append(reasons, rs...)
	}
	if len(reasons) > 0 {
		return nil, &ValidationError{Reasons: dedupeStrings(reasons)}
	}
	if rs := validateConfirmedCapacity(cand); len(rs) > 0 {
		return nil, &ValidationError{Reasons: rs}
	}

	// Determine the dirty region from the OLD topology so unrelated groups
	// are never solved or even traversed by the allocation engine.
	oldComps := e.st.componentsFrom(allOrderRoots(e.st))
	oldCompOfNode := map[string]*component{}
	region := map[string]bool{}
	regionOldKeys := map[string]bool{}
	addSeed := func(seed string) {
		if seed == "" {
			return
		}
		if c := oldCompOfNode[seed]; c != nil {
			regionOldKeys[c.info.Key] = true
			for n := range c.nodes {
				region[n] = true
			}
		} else {
			region[seed] = true
		}
	}
	for _, c := range oldComps {
		for n := range c.nodes {
			oldCompOfNode[n] = c
		}
	}
	for i := range ops {
		e.collectSeeds(&ops[i], addSeed)
	}

	// Commit the candidate.
	for k := range touchedConf {
		cand.confirmedBy[k] = bid
	}
	e.st = cand
	e.batchSeq = nextSeq
	e.version++

	// Discover the new components intersecting the dirty region and solve
	// only those.
	roots := make([]string, 0, len(region))
	for n := range region {
		roots = append(roots, n)
	}
	sort.Strings(roots)
	dirtyComps := e.st.componentsFrom(roots)
	for _, c := range dirtyComps {
		prob := e.problemFor(c)
		sol, err := SolveGroup(prob)
		if err != nil {
			return nil, err
		}
		e.cache[c.info.Key] = &cachedGroup{info: c.info, sol: sol, tempBatch: bid}
	}

	// Merge topology descriptors: keep untouched groups' descriptors and
	// cached plans, replace only the dirty region's components.
	merged := make([]GroupInfo, 0, len(e.comps)+len(dirtyComps))
	newKeySet := map[string]bool{}
	for _, ci := range e.comps {
		if regionOldKeys[ci.Key] {
			continue
		}
		if cg, ok := e.cache[ci.Key]; ok {
			merged = append(merged, cg.info)
			newKeySet[ci.Key] = true
		}
	}
	for _, c := range dirtyComps {
		merged = append(merged, c.info)
		newKeySet[c.info.Key] = true
	}
	sortGroupInfos(e.st, merged)
	e.comps = merged

	// Prune cache entries for components that no longer exist.
	for k := range e.cache {
		if !newKeySet[k] {
			delete(e.cache, k)
		}
	}
	e.rebuildTemp()

	changes := diffPortions(beforeConf, beforeTemp, e.st.confirmed, e.temp)
	traversals := e.buildTraversals(dirtyComps, changes)

	rec := e.buildRecord(e.batchSeq, bid, "update", req.Note, ops, changes, traversals)
	e.batches = append(e.batches, *rec)
	e.batchIdx[bid] = len(e.batches) - 1
	return rec, nil
}

// RecomputeAll re-solves every group from the current state, ignoring the
// incremental cache, and refreshes cached plans. It creates no batch and
// is the reference used to prove incremental results equal full
// recomputation.
func (e *Engine) RecomputeAll() State {
	e.mu.Lock()
	defer e.mu.Unlock()

	comps := e.st.componentsFrom(allOrderRoots(e.st))
	newCache := make(map[string]*cachedGroup, len(comps))
	for _, c := range comps {
		sol, err := SolveGroup(e.problemFor(c))
		if err != nil {
			continue
		}
		tb := ""
		if old, ok := e.cache[c.info.Key]; ok {
			tb = old.tempBatch
		}
		newCache[c.info.Key] = &cachedGroup{info: c.info, sol: sol, tempBatch: tb}
	}
	e.cache = newCache
	e.comps = infosOf(comps)
	e.rebuildTemp()
	return e.buildState()
}

// State returns a deep-ish deterministic snapshot of the current version.
func (e *Engine) State() State {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.buildState()
}

// Batch returns a stored batch record by ID.
func (e *Engine) Batch(id string) (BatchRecord, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	idx, ok := e.batchIdx[id]
	if !ok {
		return BatchRecord{}, false
	}
	return e.batches[idx], true
}

// Batches returns all committed batch records in commit order.
func (e *Engine) Batches() []BatchRecord {
	e.mu.Lock()
	defer e.mu.Unlock()
	out := make([]BatchRecord, len(e.batches))
	copy(out, e.batches)
	return out
}

// LastBatchID returns the ID of the latest committed batch.
func (e *Engine) LastBatchID() string {
	e.mu.Lock()
	defer e.mu.Unlock()
	if len(e.batches) == 0 {
		return ""
	}
	return e.batches[len(e.batches)-1].BatchID
}

// ---- internal apply / validation ----

func (e *Engine) applyOp(st *engineState, op *Op, bid string, confirmAdd map[edgeID]int, touched map[edgeID]bool) []string {
	var reasons []string
	switch op.Type {
	case opUpsertSlot:
		in := op.Slot
		if in == nil {
			in = &SlotInput{ID: op.ID, Capacity: op.Capacity}
		}
		if in.ID == "" {
			return []string{"upsert_slot: slot id is required"}
		}
		if in.Capacity < 0 {
			reasons = append(reasons, fmt.Sprintf("slot %q: capacity must be >= 0, got %d", in.ID, in.Capacity))
		}
		if existing, ok := st.slots[in.ID]; ok {
			used := confirmedSlotUsage(st.confirmed, in.ID)
			if in.Capacity < used {
				reasons = append(reasons, fmt.Sprintf("slot %q: capacity %d is below confirmed usage %d (confirmed allocations cannot move)", in.ID, in.Capacity, used))
			}
			existing.Capacity = in.Capacity
		} else {
			st.slots[in.ID] = &Slot{ID: in.ID, Capacity: in.Capacity}
			st.slotOrder = append(st.slotOrder, in.ID)
		}
	case opUpsertOrder:
		in := op.Order
		if in == nil {
			in = &OrderInput{ID: op.OrderID, Units: op.Units, Priority: op.Priority, Compatible: op.Compatible, Cost: mergeCostMaps(op.Cost, op.Costs)}
		}
		o := inputToOrder(*in, -1)
		if existing, ok := st.orders[o.ID]; ok {
			o.Seq = existing.Seq
		} else {
			o.Seq = len(st.orderOrder)
			st.orderOrder = append(st.orderOrder, o.ID)
		}
		reasons = append(reasons, validateOrderDef(o, st)...)
		if len(reasons) == 0 || st.orders[o.ID] != nil {
			// Confirmed-constraint checks against the committed/candidate
			// confirmed ledger.
			confTotal := confirmedOrderUsage(st.confirmed, o.ID)
			if o.Units < confTotal {
				reasons = append(reasons, fmt.Sprintf("order %q: units %d is below confirmed total %d (confirmed allocations cannot be removed)", o.ID, o.Units, confTotal))
			}
			newCompat := map[string]bool{}
			for _, sid := range o.Compatible {
				newCompat[sid] = true
			}
			for k, c := range st.confirmed {
				if k.Order == o.ID && c > 0 && !newCompat[k.Slot] {
					reasons = append(reasons, fmt.Sprintf("order %q: new compatibility set drops slot %q which holds %d confirmed units", o.ID, k.Slot, c))
				}
			}
		}
		if len(reasons) == 0 {
			st.orders[o.ID] = o
		}
	case opCancelOrder:
		id := op.OrderID
		if id == "" {
			id = op.ID
		}
		o, ok := st.orders[id]
		if !ok {
			return []string{fmt.Sprintf("cancel_order: order %q does not exist", id)}
		}
		if !o.Active {
			return []string{fmt.Sprintf("cancel_order: order %q is already cancelled", id)}
		}
		if c := confirmedOrderUsage(st.confirmed, id); c > 0 {
			return []string{fmt.Sprintf("cancel_order: order %q has %d confirmed units; confirmed allocations cannot be cancelled (reduce via a new demand version is not allowed below confirmed)", id, c)}
		}
		o.Active = false
	case opConfirm:
		items := op.Items
		if len(items) == 0 {
			// Confirm-all form: confirm every currently temporary line
			// of the named order.
			confirmOrderID := firstNonEmpty(op.OrderID, op.ID)
			confirmOrder := st.orders[confirmOrderID]
			if confirmOrder == nil {
				return []string{fmt.Sprintf("confirm: order %q does not exist", confirmOrderID)}
			}
			if !confirmOrder.Active {
				return []string{fmt.Sprintf("confirm: order %q is cancelled", confirmOrderID)}
			}
			for _, sid := range confirmOrder.Compatible {
				k := edgeID{Order: confirmOrderID, Slot: sid}
				if x := e.temp[k]; x > 0 {
					items = append(items, ConfirmItem{OrderID: confirmOrderID, SlotID: sid, Units: x})
				}
			}
			if len(items) == 0 {
				// Nothing temporary to confirm; this is a valid no-op.
				return nil
			}
		}
		for _, it := range items {
			if it.OrderID == "" {
				it.OrderID = firstNonEmpty(op.OrderID, op.ID)
			}
			if it.OrderID == "" || it.SlotID == "" {
				reasons = append(reasons, "confirm: orderId and slotId are required")
				continue
			}
			if it.Units <= 0 {
				reasons = append(reasons, fmt.Sprintf("confirm %s/%s: units must be positive, got %d", it.OrderID, it.SlotID, it.Units))
				continue
			}
			o, ok := st.orders[it.OrderID]
			if !ok {
				reasons = append(reasons, fmt.Sprintf("confirm: order %q does not exist", it.OrderID))
				continue
			}
			if !o.Active {
				reasons = append(reasons, fmt.Sprintf("confirm: order %q is cancelled", it.OrderID))
				continue
			}
			if _, ok := st.slots[it.SlotID]; !ok {
				reasons = append(reasons, fmt.Sprintf("confirm: slot %q does not exist", it.SlotID))
				continue
			}
			compat := false
			for _, sid := range o.Compatible {
				if sid == it.SlotID {
					compat = true
					break
				}
			}
			if !compat {
				reasons = append(reasons, fmt.Sprintf("confirm: slot %q is not compatible with order %q", it.SlotID, it.OrderID))
				continue
			}
			k := edgeID{Order: it.OrderID, Slot: it.SlotID}
			already := confirmAdd[k]
			available := e.temp[k]
			if already+it.Units > available {
				reasons = append(reasons, fmt.Sprintf("confirm %s/%s: confirm %d units but only %d temporary units are allocated (batch already confirms %d)", it.OrderID, it.SlotID, it.Units, available, already))
				continue
			}
			confirmAdd[k] += it.Units
			st.confirmed[k] += it.Units
			touched[k] = true
		}
	default:
		reasons = append(reasons, fmt.Sprintf("unknown operation type %q", op.Type))
	}
	return reasons
}

func (e *Engine) collectSeeds(op *Op, add func(string)) {
	switch op.Type {
	case opUpsertSlot:
		if op.Slot != nil {
			add(op.Slot.ID)
		} else {
			add(op.ID)
		}
	case opUpsertOrder:
		if op.Order != nil {
			add(op.Order.ID)
			for _, s := range op.Order.Compatible {
				add(s)
			}
		}
	case opCancelOrder:
		add(op.OrderID)
		if op.OrderID == "" {
			add(op.ID)
		}
	case opConfirm:
		if op.OrderID != "" {
			add(op.OrderID)
		}
		for _, it := range op.Items {
			add(it.OrderID)
			add(it.SlotID)
		}
	}
}

// ---- components / groups ----

type component struct {
	info   GroupInfo
	nodes  map[string]bool
	orders []*Order
	slots  []*Slot
}

func allOrderRoots(st *engineState) []string {
	roots := make([]string, 0, len(st.orderOrder))
	for _, id := range st.orderOrder {
		if o := st.orders[id]; o != nil && o.Active {
			roots = append(roots, id)
		}
	}
	return roots
}

func (st *engineState) neighbors(node string) []string {
	if o, ok := st.orders[node]; ok && o.Active {
		return append([]string(nil), o.Compatible...)
	}
	var out []string
	for _, o := range st.orders {
		if !o.Active {
			continue
		}
		for _, sid := range o.Compatible {
			if sid == node {
				out = append(out, o.ID)
				break
			}
		}
	}
	sort.Strings(out)
	return out
}

// componentsFrom runs BFS over the compatibility graph starting at roots
// and returns every order-containing component reached. Shared visited
// state means roots in the same component yield one component.
func (st *engineState) componentsFrom(roots []string) []*component {
	visited := map[string]bool{}
	var comps []*component
	for _, root := range roots {
		if root == "" || visited[root] {
			continue
		}
		queue := []string{root}
		visited[root] = true
		nodes := map[string]bool{}
		for len(queue) > 0 {
			u := queue[0]
			queue = queue[1:]
			nodes[u] = true
			for _, v := range st.neighbors(u) {
				if !visited[v] {
					visited[v] = true
					queue = append(queue, v)
				}
			}
		}
		c := st.makeComponent(nodes)
		if c != nil {
			comps = append(comps, c)
		}
	}
	sortComponents(st, comps)
	return comps
}

func (st *engineState) makeComponent(nodes map[string]bool) *component {
	var orders []*Order
	var slots []*Slot
	for id := range nodes {
		if o, ok := st.orders[id]; ok && o.Active {
			orders = append(orders, o)
		}
		if s, ok := st.slots[id]; ok {
			slots = append(slots, s)
		}
	}
	if len(orders) == 0 {
		return nil
	}
	sort.Slice(orders, func(i, j int) bool { return orders[i].Seq < orders[j].Seq })
	sort.Slice(slots, func(i, j int) bool { return slots[i].ID < slots[j].ID })

	orderIDs := make([]string, len(orders))
	slotIDs := make([]string, len(slots))
	for i, o := range orders {
		orderIDs[i] = o.ID
	}
	for i, s := range slots {
		slotIDs[i] = s.ID
	}
	key := "o:" + strings.Join(orderIDs, ",") + "|s:" + strings.Join(slotIDs, ",")
	return &component{
		info:   GroupInfo{GroupID: "group:" + orders[0].ID, Key: key, Orders: orderIDs, Slots: slotIDs},
		nodes:  nodes,
		orders: orders,
		slots:  slots,
	}
}

func sortComponents(st *engineState, comps []*component) {
	sort.Slice(comps, func(i, j int) bool {
		si := st.orders[comps[i].orders[0].ID].Seq
		sj := st.orders[comps[j].orders[0].ID].Seq
		if si != sj {
			return si < sj
		}
		return comps[i].info.Key < comps[j].info.Key
	})
}

func sortGroupInfos(st *engineState, infos []GroupInfo) {
	sort.Slice(infos, func(i, j int) bool {
		si := st.orders[infos[i].Orders[0]].Seq
		sj := st.orders[infos[j].Orders[0]].Seq
		if si != sj {
			return si < sj
		}
		return infos[i].Key < infos[j].Key
	})
}

func infosOf(comps []*component) []GroupInfo {
	out := make([]GroupInfo, len(comps))
	for i, c := range comps {
		out[i] = c.info
	}
	return out
}

func (e *Engine) problemFor(c *component) *GroupProblem {
	conf := map[edgeID]int{}
	orderSet := map[string]bool{}
	for _, o := range c.orders {
		orderSet[o.ID] = true
	}
	for k, v := range e.st.confirmed {
		if v > 0 && orderSet[k.Order] {
			conf[k] = v
		}
	}
	return &GroupProblem{GroupID: c.info.GroupID, Orders: c.orders, Slots: c.slots, Confirmed: conf}
}

func (e *Engine) storeAll(comps []*component, bid string) {
	for _, c := range comps {
		sol, err := SolveGroup(e.problemFor(c))
		if err != nil {
			continue
		}
		e.cache[c.info.Key] = &cachedGroup{info: c.info, sol: sol, tempBatch: bid}
	}
}

func (e *Engine) rebuildTemp() {
	e.temp = map[edgeID]int{}
	for _, cg := range e.cache {
		for k, v := range cg.sol.Temp {
			e.temp[k] = v
		}
	}
}

// ---- records / snapshots / diff ----

func (e *Engine) buildRecord(seq int, bid, kind, note string, ops []Op, changes []ChangeEntry, traversals []GroupTraversal) *BatchRecord {
	rec := &BatchRecord{
		Seq:               seq,
		BatchID:           bid,
		Kind:              kind,
		Note:              note,
		Ops:               ops,
		Version:           e.version,
		Changes:           changes,
		GroupsTotal:       len(e.comps),
		GroupsTraversed:   0,
		GroupsReallocated: 0,
		Groups:            traversals,
		Scores:            computeScores(e.st, e.temp),
	}
	for _, t := range traversals {
		if t.Traversed {
			rec.GroupsTraversed++
		}
		if t.Reallocated {
			rec.GroupsReallocated++
		}
	}
	return rec
}

func (e *Engine) buildTraversals(dirty []*component, changes []ChangeEntry) []GroupTraversal {
	out := make([]GroupTraversal, 0, len(dirty))
	for _, c := range dirty {
		oset := map[string]bool{}
		for _, id := range c.info.Orders {
			oset[id] = true
		}
		n := 0
		for _, ch := range changes {
			if oset[ch.OrderID] {
				n++
			}
		}
		out = append(out, GroupTraversal{
			GroupID:      c.info.GroupID,
			Key:          c.info.Key,
			Orders:       append([]string(nil), c.info.Orders...),
			Slots:        append([]string(nil), c.info.Slots...),
			Traversed:    true,
			Reallocated:  n > 0,
			ChangedLines: n,
		})
	}
	return out
}

type portionKey struct {
	e     edgeID
	state string
}

func portionMap(conf, temp map[edgeID]int) map[portionKey]int {
	m := make(map[portionKey]int, len(conf)+len(temp))
	for k, v := range conf {
		if v > 0 {
			m[portionKey{k, "confirmed"}] = v
		}
	}
	for k, v := range temp {
		if v > 0 {
			m[portionKey{k, "temporary"}] = v
		}
	}
	return m
}

func diffPortions(beforeConf, beforeTemp, afterConf, afterTemp map[edgeID]int) []ChangeEntry {
	before := portionMap(beforeConf, beforeTemp)
	after := portionMap(afterConf, afterTemp)
	keys := map[portionKey]bool{}
	for k := range before {
		keys[k] = true
	}
	for k := range after {
		keys[k] = true
	}
	var changes []ChangeEntry
	for pk := range keys {
		from := before[pk]
		to := after[pk]
		if from == to {
			continue
		}
		ch := ChangeEntry{OrderID: pk.e.Order, SlotID: pk.e.Slot, State: pk.state, From: from, To: to, Delta: to - from}
		switch {
		case from == 0 && to > 0:
			ch.Kind = "added"
		case from > 0 && to == 0:
			ch.Kind = "removed"
		case pk.state == "confirmed" && to > from:
			ch.Kind = "confirmed"
		case to > from:
			ch.Kind = "increased"
		default:
			ch.Kind = "decreased"
		}
		changes = append(changes, ch)
	}
	sortChanges(changes)
	return changes
}

func sortChanges(changes []ChangeEntry) {
	sort.SliceStable(changes, func(i, j int) bool {
		a, b := changes[i], changes[j]
		if a.OrderID != b.OrderID {
			return a.OrderID < b.OrderID
		}
		if a.SlotID != b.SlotID {
			return a.SlotID < b.SlotID
		}
		if a.State != b.State {
			return a.State == "confirmed" // confirmed first
		}
		return a.Kind < b.Kind
	})
}

func (e *Engine) buildState() State {
	st := e.st
	state := State{
		Version:     e.version,
		BatchSeq:    e.batchSeq,
		Slots:       []SlotStatus{},
		Orders:      []OrderStatus{},
		Allocations: []AllocationItem{},
		Lines:       []AllocationLine{},
		Groups:      append([]GroupInfo(nil), e.comps...),
		Scores:      computeScores(st, e.temp),
	}
	if len(e.batches) > 0 {
		last := e.batches[len(e.batches)-1]
		state.LastBatchID = last.BatchID
		lb := last
		state.LastBatch = &lb
	}

	// Slot statuses in lexicographic slot ID order.
	slotIDs := sortedKeys(st.slots)
	for _, id := range slotIDs {
		s := st.slots[id]
		confUsed := confirmedSlotUsage(st.confirmed, id)
		tempUsed := 0
		for k, v := range e.temp {
			if k.Slot == id {
				tempUsed += v
			}
		}
		used := confUsed + tempUsed
		free := s.Capacity - used
		if free < 0 {
			free = 0
		}
		state.Slots = append(state.Slots, SlotStatus{
			ID: id, Capacity: s.Capacity,
			ConfirmedUsed: confUsed, TemporaryUsed: tempUsed,
			Used: used, Free: free,
		})
	}

	edgeTempBatch := map[edgeID]string{}
	for _, cg := range e.cache {
		for k := range cg.sol.Temp {
			edgeTempBatch[k] = cg.tempBatch
		}
	}

	// Order statuses and canonical allocation items/lines in business ID
	// input order, then declared compatible-slot order.
	for _, oid := range st.orderOrder {
		o := st.orders[oid]
		confTotal := confirmedOrderUsage(st.confirmed, oid)
		tempTotal := 0
		for _, sid := range o.Compatible {
			tempTotal += e.temp[edgeID{Order: oid, Slot: sid}]
		}
		fulfilled := confTotal + tempTotal
		unmet := o.Units - fulfilled
		if unmet < 0 {
			unmet = 0
		}
		status := "unmet"
		switch {
		case !o.Active:
			status = "cancelled"
			unmet = 0
		case unmet == 0:
			status = "fulfilled"
		case fulfilled > 0:
			status = "partial"
		}
		state.Orders = append(state.Orders, OrderStatus{
			ID: o.ID, Seq: o.Seq, Priority: o.Priority.String(),
			Units: o.Units, Active: o.Active, Compatible: append([]string(nil), o.Compatible...),
			ConfirmedUnits: confTotal, TemporaryUnits: tempTotal,
			FulfilledUnits: fulfilled, UnmetUnits: unmet, Status: status,
		})

		for _, sid := range o.Compatible {
			k := edgeID{Order: o.ID, Slot: sid}
			c := st.confirmed[k]
			t := e.temp[k]
			if c == 0 && t == 0 {
				continue
			}
			if c > 0 {
				state.Allocations = append(state.Allocations, AllocationItem{
					OrderID: o.ID, SlotID: sid, Units: c,
					State: "confirmed", BatchID: st.confirmedBy[k],
				})
			}
			if t > 0 {
				state.Allocations = append(state.Allocations, AllocationItem{
					OrderID: o.ID, SlotID: sid, Units: t,
					State: "temporary", BatchID: edgeTempBatch[k],
				})
			}
			line := AllocationLine{
				OrderID: o.ID, SlotID: sid,
				ConfirmedUnits: c, TemporaryUnits: t, Units: c + t,
				ConfirmedBatchID: st.confirmedBy[k],
				TemporaryBatchID: edgeTempBatch[k],
			}
			switch {
			case c > 0 && t > 0:
				line.State = "mixed"
			case c > 0:
				line.State = "confirmed"
			default:
				line.State = "temporary"
			}
			if t > 0 {
				line.BatchID = edgeTempBatch[k]
			} else {
				line.BatchID = st.confirmedBy[k]
			}
			state.Lines = append(state.Lines, line)
		}
	}
	return state
}

// ---- pure helpers / validation ----

func inputToOrder(in OrderInput, seq int) *Order {
	cost := mergeCostMaps(in.Cost, in.Costs)
	return &Order{
		ID:         in.ID,
		Priority:   in.Priority,
		Units:      in.Units,
		Compatible: append([]string(nil), in.Compatible...),
		Cost:       cost,
		Active:     true,
		Seq:        seq,
	}
}

func validateOrderDef(o *Order, st *engineState) []string {
	var reasons []string
	if o.ID == "" {
		reasons = append(reasons, "order: id is required")
	}
	if o.Units < 1 {
		reasons = append(reasons, fmt.Sprintf("order %q: units must be a positive integer, got %d", o.ID, o.Units))
	}
	if len(o.Compatible) == 0 {
		reasons = append(reasons, fmt.Sprintf("order %q: compatible must list at least one slot", o.ID))
	}
	seen := map[string]bool{}
	for _, sid := range o.Compatible {
		if sid == "" {
			reasons = append(reasons, fmt.Sprintf("order %q: compatible contains an empty slot id", o.ID))
			continue
		}
		if seen[sid] {
			reasons = append(reasons, fmt.Sprintf("order %q: compatible lists slot %q more than once", o.ID, sid))
		}
		seen[sid] = true
		if _, ok := st.slots[sid]; !ok {
			reasons = append(reasons, fmt.Sprintf("order %q: compatible slot %q does not exist (register it with upsert_slot in the same batch)", o.ID, sid))
		}
	}
	for sid, c := range o.Cost {
		if c < 0 {
			reasons = append(reasons, fmt.Sprintf("order %q: cost for slot %q must be >= 0, got %d", o.ID, sid, c))
		}
		if !seen[sid] {
			reasons = append(reasons, fmt.Sprintf("order %q: cost map references slot %q which is not in compatible", o.ID, sid))
		}
	}
	return reasons
}

func validateConfirmedCapacity(st *engineState) []string {
	var reasons []string
	for id, s := range st.slots {
		used := confirmedSlotUsage(st.confirmed, id)
		if used > s.Capacity {
			reasons = append(reasons, fmt.Sprintf("slot %q: confirmed usage %d exceeds capacity %d", id, used, s.Capacity))
		}
	}
	return reasons
}

func confirmedOrderUsage(conf map[edgeID]int, orderID string) int {
	total := 0
	for k, v := range conf {
		if k.Order == orderID {
			total += v
		}
	}
	return total
}

func confirmedSlotUsage(conf map[edgeID]int, slotID string) int {
	total := 0
	for k, v := range conf {
		if k.Slot == slotID {
			total += v
		}
	}
	return total
}

func computeScores(st *engineState, temp map[edgeID]int) Scores {
	var sc Scores
	var totalCost int64
	for _, id := range st.orderOrder {
		o := st.orders[id]
		if !o.Active {
			continue
		}
		conf := confirmedOrderUsage(st.confirmed, id)
		tt := 0
		for _, sid := range o.Compatible {
			tt += temp[edgeID{Order: id, Slot: sid}]
		}
		ful := conf + tt
		if o.Priority == PriorityHigh {
			sc.HighFulfilled += ful
			sc.HighDemand += o.Units
		} else {
			sc.NormalFulfilled += ful
			sc.NormalDemand += o.Units
		}
		for _, sid := range o.Compatible {
			c := st.confirmed[edgeID{Order: id, Slot: sid}]
			t := temp[edgeID{Order: id, Slot: sid}]
			unit := o.Cost[sid]
			sc.TemporaryCost += int64(t * unit)
			totalCost += int64((c + t) * unit)
		}
	}
	sc.TotalCost = totalCost
	return sc
}

func sortedKeys[V any](m map[string]V) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func cloneEdgeInt(m map[edgeID]int) map[edgeID]int {
	out := make(map[edgeID]int, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func dedupeStrings(in []string) []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range in {
		if s == "" || seen[s] {
			continue
		}
		seen[s] = true
		out = append(out, s)
	}
	return out
}
