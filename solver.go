package pilot

import (
	"container/list"
	"math/big"
	"sort"
)

// edgeID identifies an order/slot allocation edge.
type edgeID struct {
	Order string
	Slot  string
}

// GroupProblem is the self-contained optimization input for one mutually
// incompatible group. Orders must be ordered by their global input sequence
// (ascending Order.Seq); Slots is the group's slot set.
type GroupProblem struct {
	GroupID   string
	Orders    []*Order
	Slots     []*Slot
	Confirmed map[edgeID]int // fixed confirmed units per edge
}

// GroupSolution is the canonical optimum for a group: temporary edge flows
// plus the temporary objective contributions.
type GroupSolution struct {
	GroupID string
	Temp    map[edgeID]int
	High    int // high-priority temporary units
	Normal  int // normal-priority temporary units
	Cost    int64
}

// mcfEdge is a residual-network edge with an arbitrary-precision cost.
type mcfEdge struct {
	to   int
	rev  int
	cap  int
	cost *big.Int
}

type mcfGraph struct {
	g [][]*mcfEdge
}

func newMCFGraph(n int) *mcfGraph {
	return &mcfGraph{g: make([][]*mcfEdge, n)}
}

func (m *mcfGraph) addEdge(from, to, cap int, cost *big.Int) *mcfEdge {
	f := &mcfEdge{to: to, rev: len(m.g[to]), cap: cap, cost: cost}
	r := &mcfEdge{to: from, rev: len(m.g[from]), cap: 0, cost: new(big.Int).Neg(cost)}
	m.g[from] = append(m.g[from], f)
	m.g[to] = append(m.g[to], r)
	return f
}

// shortestPath runs SPFA (Bellman-Ford queue) with big.Int distances. It
// returns the parent node/edge indices and the path cost, or nil if t is
// unreachable. The network stays free of negative cycles because each
// augmentation follows a shortest path from a min-cost flow invariant.
func (m *mcfGraph) shortestPath(s, t int) (pv []int, pe []int, dist []*big.Int, ok bool) {
	n := len(m.g)
	dist = make([]*big.Int, n)
	pv = make([]int, n)
	pe = make([]int, n)
	inQ := make([]bool, n)
	for i := range pv {
		pv[i] = -1
	}
	dist[s] = big.NewInt(0)
	q := list.New()
	q.PushBack(s)
	inQ[s] = true
	for q.Len() > 0 {
		el := q.Front()
		u := el.Value.(int)
		q.Remove(el)
		inQ[u] = false
		for ei, e := range m.g[u] {
			if e.cap <= 0 {
				continue
			}
			nd := new(big.Int).Add(dist[u], e.cost)
			if dist[e.to] == nil || nd.Cmp(dist[e.to]) < 0 {
				dist[e.to] = nd
				pv[e.to] = u
				pe[e.to] = ei
				if !inQ[e.to] {
					q.PushBack(e.to)
					inQ[e.to] = true
				}
			}
		}
	}
	if dist[t] == nil {
		return nil, nil, nil, false
	}
	return pv, pe, dist, true
}

// SolveGroup computes the canonical lexicographic optimum for one group.
//
// The three objective layers plus the business-ID tie-break are scalarized
// into one big-integer edge cost using super-increasing (mixed-radix)
// weights, so a single min-cost max-flow produces the unique canonical
// solution that an exhaustive enumerator would select.
func SolveGroup(p *GroupProblem) (*GroupSolution, error) {
	sol := &GroupSolution{GroupID: p.GroupID, Temp: map[edgeID]int{}}

	slotIndex := make(map[string]int, len(p.Slots))
	for i, s := range p.Slots {
		slotIndex[s.ID] = i
	}

	confirmedOrder := make(map[string]int, len(p.Orders))
	confirmedSlot := make(map[string]int, len(p.Slots))
	for e, c := range p.Confirmed {
		if c <= 0 {
			continue
		}
		confirmedOrder[e.Order] += c
		confirmedSlot[e.Slot] += c
	}

	// Remaining (temporary) demand per order and free capacity per slot.
	rem := make([]int, len(p.Orders))
	U := 0
	for i, o := range p.Orders {
		r := o.Units - confirmedOrder[o.ID]
		if r < 0 {
			// Engine validation prevents this; keep the solver defensive.
			r = 0
		}
		rem[i] = r
		U += r
	}
	freeCap := make([]int, len(p.Slots))
	Cmax := 0
	for j, s := range p.Slots {
		f := s.Capacity - confirmedSlot[s.ID]
		if f < 0 {
			f = 0
		}
		freeCap[j] = f
	}

	// Collect cells in canonical tie order: orders by input sequence,
	// slots by the order's declared compatible list.
	type cell struct {
		key  edgeID
		oi   int
		si   int
		cost int
	}
	var cells []cell
	for oi, o := range p.Orders {
		for _, sid := range o.Compatible {
			si, ok := slotIndex[sid]
			if !ok {
				continue // edge targets another group / unknown slot
			}
			c := o.Cost[sid]
			if c > Cmax {
				Cmax = c
			}
			cells = append(cells, cell{key: edgeID{o.ID, sid}, oi: oi, si: si, cost: c})
		}
	}

	// No remaining demand: nothing temporary to optimize.
	if U == 0 {
		return sol, nil
	}

	// Tie digit vector: [F_{o0}, F_{o1}, ..., F_{oN-1}, x_cell0, ...].
	// Every digit is in [0, U], so base B = U+2 makes the weighted sum a
	// unique lexicographic encoding of the digit vector.
	B := big.NewInt(int64(U + 2))
	nDigits := len(p.Orders) + len(cells)
	pow := make([]*big.Int, nDigits)
	cur := big.NewInt(1)
	for k := nDigits - 1; k >= 0; k-- {
		pow[k] = new(big.Int).Set(cur)
		cur.Mul(cur, B)
	}
	sumPow := big.NewInt(0)
	for _, w := range pow {
		sumPow.Add(sumPow, w)
	}
	tieMax := new(big.Int).Mul(big.NewInt(int64(U)), sumPow)

	// Layer weights (each higher layer dominates the full swing of all
	// lower layers).
	WC := new(big.Int).Add(tieMax, big.NewInt(1))
	costSwing := new(big.Int).Mul(WC, big.NewInt(int64(Cmax*U)))
	WN := new(big.Int).Add(costSwing, tieMax)
	WN.Add(WN, big.NewInt(1))
	WH := new(big.Int).Mul(WN, big.NewInt(int64(U)))
	WH.Add(WH, costSwing)
	WH.Add(WH, tieMax)
	WH.Add(WH, big.NewInt(1))

	// tieCoef[k] is the per-unit tie reward coefficient of cell k.
	tieCoef := make([]*big.Int, len(cells))
	for k, c := range cells {
		coef := new(big.Int).Add(pow[c.oi], pow[len(p.Orders)+k])
		tieCoef[k] = coef
	}

	// Network layout: S=0; order nodes 1..n; slot nodes 1+n..n+m; T.
	n := len(p.Orders)
	m := len(p.Slots)
	S := 0
	orderBase := 1
	slotBase := 1 + n
	T := 1 + n + m
	g := newMCFGraph(T + 1)

	type ref struct {
		key     edgeID
		e       *mcfEdge
		initCap int
	}
	var refs []ref

	zero := big.NewInt(0)
	for i, r := range rem {
		g.addEdge(S, orderBase+i, r, zero)
	}
	for k, c := range cells {
		o := p.Orders[c.oi]
		tier := WN
		if o.Priority == PriorityHigh {
			tier = WH
		}
		w := new(big.Int).Mul(big.NewInt(int64(c.cost)), WC)
		w.Sub(w, tier)
		w.Sub(w, tieCoef[k])
		e := g.addEdge(orderBase+c.oi, slotBase+c.si, rem[c.oi], w)
		refs = append(refs, ref{key: c.key, e: e, initCap: rem[c.oi]})
	}
	for j, f := range freeCap {
		g.addEdge(slotBase+j, T, f, zero)
	}
	// Bypass: required flow U may be left unallocated (unmet demand).
	g.addEdge(S, T, U, zero)

	// Successive shortest augmenting paths until flow value U.
	flow := 0
	for flow < U {
		pv, pe, _, ok := g.shortestPath(S, T)
		if !ok {
			// Bypass guarantees a path; this is defensive.
			break
		}
		add := U - flow
		for v := T; v != S; v = pv[v] {
			e := g.g[pv[v]][pe[v]]
			if e.cap < add {
				add = e.cap
			}
		}
		if add <= 0 {
			break
		}
		for v := T; v != S; v = pv[v] {
			e := g.g[pv[v]][pe[v]]
			e.cap -= add
			g.g[v][e.rev].cap += add
		}
		flow += add
	}

	for _, r := range refs {
		x := r.initCap - r.e.cap
		if x > 0 {
			sol.Temp[r.key] = x
		}
	}
	for _, o := range p.Orders {
		ot := 0
		cost := 0
		for _, sid := range o.Compatible {
			if x, ok := sol.Temp[edgeID{o.ID, sid}]; ok {
				ot += x
				cost += x * o.Cost[sid]
			}
		}
		sol.Cost += int64(cost)
		if o.Priority == PriorityHigh {
			sol.High += ot
		} else {
			sol.Normal += ot
		}
	}
	return sol, nil
}

// SortedEdgeKeys returns the solution's edge keys in canonical cell order
// (orders by Seq, slots by declared compatible order). It is used by tests
// and diagnostics.
func (s *GroupSolution) SortedEdgeKeys(orders []*Order) []edgeID {
	seen := map[edgeID]bool{}
	var keys []edgeID
	for _, o := range orders {
		for _, sid := range o.Compatible {
			k := edgeID{o.ID, sid}
			if _, ok := s.Temp[k]; ok && !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
	}
	// Add any keys not in the declared order (defensive).
	var extra []edgeID
	for k := range s.Temp {
		if !seen[k] {
			extra = append(extra, k)
		}
	}
	sort.Slice(extra, func(i, j int) bool {
		if extra[i].Order != extra[j].Order {
			return extra[i].Order < extra[j].Order
		}
		return extra[i].Slot < extra[j].Slot
	})
	return append(keys, extra...)
}
