// Package oracle provides an exhaustive enumeration reference for the
// allocation problem. It is deliberately independent of the production
// min-cost-flow solver: it enumerates every feasible integer allocation
// matrix on tiny instances and selects the winner with the same
// three-layer objective plus the business-ID tie-break.
package oracle

import (
	"sort"
)

// Key identifies an order/slot edge.
type Key struct {
	Order string
	Slot  string
}

// OrderSpec is one order in canonical input order (earlier business IDs
// first). Compatible is ordered as declared.
type OrderSpec struct {
	ID         string
	High       bool
	Units      int
	Compatible []string
	Cost       map[string]int // per-unit transfer cost per slot; missing => 0
}

// SlotSpec is one slot.
type SlotSpec struct {
	ID       string
	Capacity int
}

// Problem is a small allocation instance. Confirmed holds immutable
// loading-checked units per edge.
type Problem struct {
	Orders    []OrderSpec
	Slots     []SlotSpec
	Confirmed map[Key]int
}

// Solution is the exhaustive canonical optimum.
type Solution struct {
	Temp            map[Key]int
	HighFulfilled   int // includes confirmed
	NormalFulfilled int // includes confirmed
	HighDemand      int
	NormalDemand    int
	TotalCost       int64 // includes confirmed
	TemporaryCost   int64
	Explored        int // number of complete feasible vectors enumerated
}

type cell struct {
	key Key
	oi  int
	si  int
}

type evaluation struct {
	x      map[Key]int
	high   int
	normal int
	cost   int64
	tie    []int // order-fulfilled digits then cell digits
}

// Solve enumerates all feasible temporary allocations and returns the
// canonical optimum. Instances should be tiny (a handful of orders, units
// and slots) because enumeration is exponential.
func Solve(p Problem) Solution {
	slotCap := map[string]int{}
	for _, s := range p.Slots {
		slotCap[s.ID] = s.Capacity
	}
	slotIndex := map[string]int{}
	for i, s := range p.Slots {
		slotIndex[s.ID] = i
	}

	confirmedOrder := map[string]int{}
	confirmedSlot := map[string]int{}
	confirmedCost := int64(0)
	for k, c := range p.Confirmed {
		if c <= 0 {
			continue
		}
		confirmedOrder[k.Order] += c
		confirmedSlot[k.Slot] += c
		if o := findOrder(p.Orders, k.Order); o != nil {
			confirmedCost += int64(c) * int64(o.Cost[k.Slot])
		}
	}

	highDemand, normalDemand := 0, 0
	for _, o := range p.Orders {
		if o.High {
			highDemand += o.Units
		} else {
			normalDemand += o.Units
		}
	}

	// Canonical cell order: orders by input slice order, edges by the
	// declared compatible list order.
	var cells []cell
	for oi, o := range p.Orders {
		for _, sid := range o.Compatible {
			if _, ok := slotIndex[sid]; !ok {
				continue
			}
			cells = append(cells, cell{key: Key{Order: o.ID, Slot: sid}, oi: oi, si: slotIndex[sid]})
		}
	}
	// Deterministic slot order for capacity bookkeeping.
	slotIDs := make([]string, 0, len(p.Slots))
	for _, s := range p.Slots {
		slotIDs = append(slotIDs, s.ID)
	}
	sort.Strings(slotIDs)

	orderRem := make([]int, len(p.Orders))
	for i, o := range p.Orders {
		r := o.Units - confirmedOrder[o.ID]
		if r < 0 {
			r = 0
		}
		orderRem[i] = r
	}
	slotFree := make([]int, len(p.Slots))
	for i, s := range p.Slots {
		f := s.Capacity - confirmedSlot[s.ID]
		if f < 0 {
			f = 0
		}
		slotFree[i] = f
	}

	x := make(map[Key]int, len(cells))
	orderUsed := make([]int, len(p.Orders))
	slotUsed := make([]int, len(p.Slots))

	var best *evaluation
	explored := 0

	var evaluate func()
	evaluate = func() {
		explored++
		ev := &evaluation{x: make(map[Key]int, len(x)), tie: make([]int, 0, len(p.Orders)+len(cells))}
		for k, v := range x {
			if v > 0 {
				ev.x[k] = v
			}
		}
		for oi, o := range p.Orders {
			fulfilled := confirmedOrder[o.ID] + orderUsed[oi]
			if o.High {
				ev.high += fulfilled
			} else {
				ev.normal += fulfilled
			}
			ev.tie = append(ev.tie, orderUsed[oi]) // earlier order total first
		}
		var tempCost int64
		for _, c := range cells {
			v := x[c.key]
			o := p.Orders[c.oi]
			tempCost += int64(v) * int64(o.Cost[c.key.Slot])
			ev.tie = append(ev.tie, v) // then edge-level stable digits
		}
		ev.cost = confirmedCost + tempCost
		if best == nil || candidateBetter(ev, best) {
			best = ev
		}
	}

	var dfs func(k int)
	dfs = func(k int) {
		if k == len(cells) {
			evaluate()
			return
		}
		c := cells[k]
		// Maximum units assignable on this edge given remaining demand
		// and remaining slot capacity.
		maxByOrder := orderRem[c.oi] - orderUsed[c.oi]
		maxBySlot := slotFree[c.si] - slotUsed[c.si]
		maxV := maxByOrder
		if maxBySlot < maxV {
			maxV = maxBySlot
		}
		if maxV < 0 {
			maxV = 0
		}
		for v := 0; v <= maxV; v++ {
			if v > 0 {
				x[c.key] = v
				orderUsed[c.oi] += v
				slotUsed[c.si] += v
			}
			dfs(k + 1)
			if v > 0 {
				orderUsed[c.oi] -= v
				slotUsed[c.si] -= v
				delete(x, c.key)
			}
		}
	}
	dfs(0)

	out := Solution{
		Temp:            map[Key]int{},
		HighFulfilled:   best.high,
		NormalFulfilled: best.normal,
		HighDemand:      highDemand,
		NormalDemand:    normalDemand,
		TotalCost:       best.cost,
		TemporaryCost:   best.cost - confirmedCost,
		Explored:        explored,
	}
	for k, v := range best.x {
		out.Temp[k] = v
	}
	return out
}

// candidateBetter reports whether a beats b under the canonical ordering:
// more high units, then more normal units, then lower cost, then
// lexicographically larger business-ID tie vector.
func candidateBetter(a, b *evaluation) bool {
	if a.high != b.high {
		return a.high > b.high
	}
	if a.normal != b.normal {
		return a.normal > b.normal
	}
	if a.cost != b.cost {
		return a.cost < b.cost
	}
	for i := range a.tie {
		if a.tie[i] != b.tie[i] {
			return a.tie[i] > b.tie[i]
		}
	}
	return false // identical canonical vector
}

func findOrder(orders []OrderSpec, id string) *OrderSpec {
	for i := range orders {
		if orders[i].ID == id {
			return &orders[i]
		}
	}
	return nil
}
