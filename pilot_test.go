package pilot_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"os"
	"reflect"
	"strconv"
	"testing"
	"time"

	pilot "example.com/service-pilot/s06"
	"example.com/service-pilot/s06/internal/oracle"
)

// ---------- test helpers ----------

func lineOf(st pilot.State, orderID, slotID string) (pilot.AllocationLine, bool) {
	for _, l := range st.Lines {
		if l.OrderID == orderID && l.SlotID == slotID {
			return l, true
		}
	}
	return pilot.AllocationLine{OrderID: orderID, SlotID: slotID}, false
}

func tempOf(st pilot.State, orderID, slotID string) int {
	l, _ := lineOf(st, orderID, slotID)
	return l.TemporaryUnits
}

func confOf(st pilot.State, orderID, slotID string) int {
	l, _ := lineOf(st, orderID, slotID)
	return l.ConfirmedUnits
}

func orderStatus(st pilot.State, id string) pilot.OrderStatus {
	for _, o := range st.Orders {
		if o.ID == id {
			return o
		}
	}
	return pilot.OrderStatus{}
}

// edgeAllocMap maps (order,slot) -> {confirmed, temporary}.
func edgeAllocMap(st pilot.State) map[[2]string][2]int {
	m := map[[2]string][2]int{}
	for _, l := range st.Lines {
		m[[2]string{l.OrderID, l.SlotID}] = [2]int{l.ConfirmedUnits, l.TemporaryUnits}
	}
	return m
}

func oracleProblem(doc pilot.InitialDoc, st pilot.State) oracle.Problem {
	p := oracle.Problem{Confirmed: map[oracle.Key]int{}}
	for _, o := range doc.Orders {
		spec := oracle.OrderSpec{
			ID:         o.ID,
			High:       o.Priority == pilot.PriorityHigh,
			Units:      o.Units,
			Compatible: append([]string(nil), o.Compatible...),
			Cost:       map[string]int{},
		}
		for s, c := range o.Cost {
			spec.Cost[s] = c
		}
		for s, c := range o.Costs {
			spec.Cost[s] = c
		}
		p.Orders = append(p.Orders, spec)
	}
	seenSlot := map[string]bool{}
	for id, c := range doc.Capacity {
		p.Slots = append(p.Slots, oracle.SlotSpec{ID: id, Capacity: c})
		seenSlot[id] = true
	}
	for _, s := range doc.Slots {
		if !seenSlot[s.ID] {
			p.Slots = append(p.Slots, oracle.SlotSpec{ID: s.ID, Capacity: s.Capacity})
		}
	}
	for _, l := range st.Lines {
		if l.ConfirmedUnits > 0 {
			p.Confirmed[oracle.Key{Order: l.OrderID, Slot: l.SlotID}] = l.ConfirmedUnits
		}
	}
	return p
}

// assertOracleMatches exhaustively verifies the engine's allocation against
// the independent enumeration reference, including the canonical tie vector.
func assertOracleMatches(t *testing.T, doc pilot.InitialDoc, st pilot.State) {
	t.Helper()
	want := oracle.Solve(oracleProblem(doc, st))
	for _, o := range doc.Orders {
		for _, sid := range o.Compatible {
			k := oracle.Key{Order: o.ID, Slot: sid}
			got := tempOf(st, o.ID, sid)
			if got != want.Temp[k] {
				t.Fatalf("edge %s/%s temporary=%d but brute-force canonical=%d (enumerated %d vectors)",
					o.ID, sid, got, want.Temp[k], want.Explored)
			}
		}
	}
	if st.Scores.HighFulfilled != want.HighFulfilled {
		t.Fatalf("high fulfilled=%d want oracle %d", st.Scores.HighFulfilled, want.HighFulfilled)
	}
	if st.Scores.NormalFulfilled != want.NormalFulfilled {
		t.Fatalf("normal fulfilled=%d want oracle %d", st.Scores.NormalFulfilled, want.NormalFulfilled)
	}
	if st.Scores.TotalCost != want.TotalCost {
		t.Fatalf("total cost=%d want oracle %d", st.Scores.TotalCost, want.TotalCost)
	}
}

func chainDoc() pilot.InitialDoc {
	return pilot.InitialDoc{
		Capacity: map[string]int{"s1": 1, "s2": 1, "s3": 1},
		Orders: []pilot.OrderInput{
			{ID: "old1", Units: 1, Compatible: []string{"s1", "s2"}},
			{ID: "old2", Units: 1, Compatible: []string{"s2", "s3"}},
		},
	}
}

func findChange(rec *pilot.BatchRecord, orderID, slotID, state string) (pilot.ChangeEntry, bool) {
	for _, c := range rec.Changes {
		if c.OrderID == orderID && c.SlotID == slotID && c.State == state {
			return c, true
		}
	}
	return pilot.ChangeEntry{}, false
}

func assertValidationError(t *testing.T, err error) *pilot.ValidationError {
	t.Helper()
	var ve *pilot.ValidationError
	if !errors.As(err, &ve) {
		t.Fatalf("expected *pilot.ValidationError, got %T: %v", err, err)
	}
	return ve
}

// ---------- sample document ----------

func TestSampleDocument(t *testing.T) {
	raw, err := os.ReadFile("task/sample.json")
	if err != nil {
		t.Skipf("task/sample.json not readable: %v", err)
	}
	var doc pilot.InitialDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	eng := pilot.NewEngine()
	rec, err := eng.Reset(doc)
	if err != nil {
		t.Fatal(err)
	}
	st := eng.State()
	if st.Scores.NormalFulfilled != 2 || st.Scores.HighFulfilled != 0 {
		t.Fatalf("scores = %+v", st.Scores)
	}
	if got := tempOf(st, "fixed", "a"); got != 1 {
		t.Fatalf("fixed/a temp = %d, want 1", got)
	}
	if got := tempOf(st, "flexible", "b"); got != 1 {
		t.Fatalf("flexible/b temp = %d, want 1", got)
	}
	if got := tempOf(st, "flexible", "a"); got != 0 {
		t.Fatalf("flexible/a temp = %d, want 0 (a reserved for fixed)", got)
	}
	// Attribution: the load batch established every line.
	if l, ok := lineOf(st, "fixed", "a"); !ok || l.TemporaryBatchID != rec.BatchID {
		t.Fatalf("fixed/a attribution = %+v (batch %s)", l, rec.BatchID)
	}
	if rec.GroupsTotal != 1 || rec.GroupsTraversed != 1 {
		t.Fatalf("load groups total/traversed = %d/%d", rec.GroupsTotal, rec.GroupsTraversed)
	}
}

// ---------- deterministic tie-break by input business-ID order ----------

func TestTieBreakFollowsInputOrderNotLexical(t *testing.T) {
	// Array order is zebra then alpha; both only fit slot a (cap 1).
	// The earlier INPUT business ID (zebra, seq 0) must win, even though
	// "alpha" sorts lexicographically first.
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1},
		Orders: []pilot.OrderInput{
			{ID: "zebra", Units: 1, Compatible: []string{"a"}},
			{ID: "alpha", Units: 1, Compatible: []string{"a"}},
		},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	st := eng.State()
	if got := tempOf(st, "zebra", "a"); got != 1 {
		t.Fatalf("zebra/a = %d, want 1 (earlier input ID wins tie)", got)
	}
	if got := tempOf(st, "alpha", "a"); got != 0 {
		t.Fatalf("alpha/a = %d, want 0", got)
	}
	if os_ := orderStatus(st, "alpha"); os_.UnmetUnits != 1 || os_.Status != "unmet" {
		t.Fatalf("alpha status = %+v", os_)
	}
	assertOracleMatches(t, doc, st)
}

func TestPriorityLayersAndCost(t *testing.T) {
	// High order contests the only shared slot; high must be satisfied
	// before any normal unit.
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1},
		Orders: []pilot.OrderInput{
			{ID: "normal", Units: 1, Compatible: []string{"a"}},
			{ID: "high", Units: 1, Priority: pilot.PriorityHigh, Compatible: []string{"a"}},
		},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	st := eng.State()
	if st.Scores.HighFulfilled != 1 || st.Scores.NormalFulfilled != 0 {
		t.Fatalf("scores = %+v (want high=1 normal=0)", st.Scores)
	}
	if got := tempOf(st, "high", "a"); got != 1 {
		t.Fatalf("high/a = %d want 1", got)
	}
	if got := tempOf(st, "normal", "a"); got != 0 {
		t.Fatalf("normal/a = %d want 0", got)
	}
	assertOracleMatches(t, doc, st)

	// Cost layer: one order, two compatible slots, cheaper edge wins.
	doc2 := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1, "b": 1},
		Orders: []pilot.OrderInput{
			{ID: "o", Units: 1, Compatible: []string{"a", "b"}, Cost: map[string]int{"a": 5, "b": 1}},
		},
	}
	eng2 := pilot.NewEngine()
	if _, err := eng2.Reset(doc2); err != nil {
		t.Fatal(err)
	}
	st2 := eng2.State()
	if got := tempOf(st2, "o", "b"); got != 1 || tempOf(st2, "o", "a") != 0 {
		t.Fatalf("cost choice wrong: a=%d b=%d", tempOf(st2, "o", "a"), tempOf(st2, "o", "b"))
	}
	if st2.Scores.TotalCost != 1 {
		t.Fatalf("cost = %d want 1", st2.Scores.TotalCost)
	}
	assertOracleMatches(t, doc2, st2)
}

// ---------- brute-force randomized differential ----------

func randomDoc(rnd *rand.Rand) pilot.InitialDoc {
	ns := 2 + rnd.Intn(3) // 2..4 slots
	no := 2 + rnd.Intn(3) // 2..4 orders
	capacity := map[string]int{}
	for s := 0; s < ns; s++ {
		capacity["s"+strconv.Itoa(s)] = 1 + rnd.Intn(4)
	}
	var orders []pilot.OrderInput
	for o := 0; o < no; o++ {
		id := "o" + strconv.Itoa(o)
		var compat []string
		for s := 0; s < ns; s++ {
			if rnd.Intn(2) == 0 {
				compat = append(compat, "s"+strconv.Itoa(s))
			}
		}
		if len(compat) == 0 {
			compat = []string{"s" + strconv.Itoa(rnd.Intn(ns))}
		}
		oi := pilot.OrderInput{ID: id, Units: 1 + rnd.Intn(3), Compatible: compat}
		if rnd.Intn(3) == 0 {
			oi.Priority = pilot.PriorityHigh
		}
		oi.Cost = map[string]int{}
		for _, sid := range compat {
			if rnd.Intn(2) == 0 {
				oi.Cost[sid] = rnd.Intn(4)
			}
		}
		orders = append(orders, oi)
	}
	return pilot.InitialDoc{Capacity: capacity, Orders: orders}
}

func TestBruteForceRandomInstances(t *testing.T) {
	rnd := rand.New(rand.NewSource(20261204))
	for iter := 0; iter < 300; iter++ {
		doc := randomDoc(rnd)
		eng := pilot.NewEngine()
		if _, err := eng.Reset(doc); err != nil {
			t.Fatalf("iter %d reset: %v", iter, err)
		}
		assertOracleMatches(t, doc, eng.State())

		// Randomly confirm a subset of temporary lines, then the solver
		// must still match the enumerator with fixed confirmed flows.
		var items []pilot.ConfirmItem
		for _, a := range eng.State().Allocations {
			if a.State == "temporary" && rnd.Intn(2) == 0 {
				u := 1 + rnd.Intn(a.Units)
				items = append(items, pilot.ConfirmItem{OrderID: a.OrderID, SlotID: a.SlotID, Units: u})
			}
		}
		if len(items) > 0 {
			if _, err := eng.Apply(pilot.BatchRequest{
				BatchID: fmt.Sprintf("conf-%d", iter),
				Ops:     []pilot.Op{{Type: "confirm", Items: items}},
			}); err != nil {
				t.Fatalf("iter %d confirm: %v", iter, err)
			}
			assertOracleMatches(t, doc, eng.State())
		}
	}
}

// ---------- acceptance scenario 1: reallocation chain ----------

func TestReallocationChain(t *testing.T) {
	eng := pilot.NewEngine()
	if _, err := eng.Reset(chainDoc()); err != nil {
		t.Fatal(err)
	}
	st := eng.State()
	// Canonical initial plan: old1 takes its first declared slot s1;
	// old2 then takes s2 (s3 stays free).
	if tempOf(st, "old1", "s1") != 1 || tempOf(st, "old2", "s2") != 1 {
		t.Fatalf("initial plan wrong: old1/s1=%d old2/s2=%d", tempOf(st, "old1", "s1"), tempOf(st, "old2", "s2"))
	}

	// A late order with a single source s1 arrives. It must displace
	// old1 (unconfirmed), which moves to s2, displacing old2 to s3.
	rec, err := eng.Apply(pilot.BatchRequest{
		BatchID: "arrive-new1",
		Note:    "single-source late order",
		Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{
			ID: "new1", Units: 1, Compatible: []string{"s1"},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	st = eng.State()
	want := map[[2]string]int{
		{"new1", "s1"}: 1,
		{"old1", "s2"}: 1,
		{"old2", "s3"}: 1,
	}
	got := tempEdges(st)
	for k, v := range want {
		if got[k] != v {
			t.Fatalf("chain edge %v = %d, want %d; full map=%v", k, got[k], v, got)
		}
	}
	for _, k := range [][2]string{{"old1", "s1"}, {"old2", "s2"}} {
		if got[k] != 0 {
			t.Fatalf("displaced edge %v still has temp=%d", k, got[k])
		}
	}
	if rec.GroupsTotal != 1 || rec.GroupsTraversed != 1 || rec.GroupsReallocated != 1 {
		t.Fatalf("group report total/traversed/reallocated = %d/%d/%d",
			rec.GroupsTotal, rec.GroupsTraversed, rec.GroupsReallocated)
	}
	// Every moved temporary portion is attributed to the arrival batch.
	for _, a := range st.Allocations {
		if a.State == "temporary" && a.BatchID != "arrive-new1" {
			t.Fatalf("temporary allocation %s/%s attributed to %s, want arrive-new1",
				a.OrderID, a.SlotID, a.BatchID)
		}
	}
	// The batch diff records the chain moves.
	for _, c := range []struct{ o, s, state string }{
		{"old1", "s1", "temporary"}, {"old2", "s2", "temporary"},
		{"old1", "s2", "temporary"}, {"old2", "s3", "temporary"},
		{"new1", "s1", "temporary"},
	} {
		if _, ok := findChange(rec, c.o, c.s, c.state); !ok {
			t.Fatalf("change %s/%s/%s missing from batch record", c.o, c.s, c.state)
		}
	}
	// All three slots remain exactly fully used.
	for _, id := range []string{"s1", "s2", "s3"} {
		ss := slotStatus(st, id)
		if ss.Used != 1 || ss.Free != 0 {
			t.Fatalf("slot %s usage=%+v", id, ss)
		}
	}
}

func tempEdges(st pilot.State) map[[2]string]int {
	m := map[[2]string]int{}
	for _, l := range st.Lines {
		m[[2]string{l.OrderID, l.SlotID}] = l.TemporaryUnits
	}
	return m
}

func slotStatus(st pilot.State, id string) pilot.SlotStatus {
	for _, s := range st.Slots {
		if s.ID == id {
			return s
		}
	}
	return pilot.SlotStatus{}
}

// ---------- acceptance scenario 2: change after confirmation ----------

func TestConfirmThenUpdate(t *testing.T) {
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 3, "b": 3},
		Orders: []pilot.OrderInput{
			{ID: "o", Units: 5, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}},
		},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	st := eng.State()
	// Canonical: fill the first declared slot a to its cap 3, then b with 2.
	if tempOf(st, "o", "a") != 3 || tempOf(st, "o", "b") != 2 {
		t.Fatalf("initial plan a=%d b=%d", tempOf(st, "o", "a"), tempOf(st, "o", "b"))
	}

	// Loading-confirm the 3 units on a.
	if _, err := eng.Apply(pilot.BatchRequest{
		BatchID: "conf-a",
		Ops:     []pilot.Op{{Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "o", SlotID: "a", Units: 3}}}},
	}); err != nil {
		t.Fatal(err)
	}
	st = eng.State()
	if confOf(st, "o", "a") != 3 {
		t.Fatalf("confirmed o/a = %d want 3", confOf(st, "o", "a"))
	}
	if tempOf(st, "o", "b") != 2 || tempOf(st, "o", "a") != 0 {
		t.Fatalf("after confirm temp a=%d b=%d (a must be locked to confirmed)", tempOf(st, "o", "a"), tempOf(st, "o", "b"))
	}
	if l, _ := lineOf(st, "o", "a"); l.State != "confirmed" || l.ConfirmedBatchID != "conf-a" {
		t.Fatalf("o/a line = %+v", l)
	}

	// Reduce demand 5 -> 4: valid because 4 >= confirmed 3. Remaining
	// one temporary unit goes to b (a is full of confirmed units).
	upd, err := eng.Apply(pilot.BatchRequest{
		BatchID: "down-4",
		Ops:     []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 4, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	st = eng.State()
	if confOf(st, "o", "a") != 3 || lineOfSafe(st, "o", "a").ConfirmedBatchID != "conf-a" {
		t.Fatal("confirmed allocation moved or lost after demand update")
	}
	if tempOf(st, "o", "b") != 1 {
		t.Fatalf("o/b temp = %d want 1", tempOf(st, "o", "b"))
	}
	if os_ := orderStatus(st, "o"); os_.FulfilledUnits != 4 || os_.UnmetUnits != 0 {
		t.Fatalf("order status = %+v", os_)
	}
	if c, ok := findChange(upd, "o", "b", "temporary"); !ok || c.From != 2 || c.To != 1 {
		t.Fatalf("expected o/b 2->1 decrease, got %+v ok=%v", c, ok)
	}

	// Invalid: demand below confirmed total -> whole batch rejected and
	// the previous version is retained.
	before := eng.State()
	beforeJSON, _ := json.Marshal(before)
	for _, bad := range []pilot.BatchRequest{
		{BatchID: "bad-units", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 2, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}}}},
		{BatchID: "bad-compat", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 4, Priority: pilot.PriorityHigh, Compatible: []string{"b"}}}}},
		{BatchID: "bad-zero", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 0, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}}}},
		{BatchID: "bad-slot", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 4, Priority: pilot.PriorityHigh, Compatible: []string{"a", "zzz"}}}}},
		{BatchID: "bad-confirm", Ops: []pilot.Op{{Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "o", SlotID: "b", Units: 99}}}}},
	} {
		_, err := eng.Apply(bad)
		ve := assertValidationError(t, err)
		t.Logf("rejected %s: %v", bad.BatchID, ve.Reasons)
		afterJSON, _ := json.Marshal(eng.State())
		if !bytes.Equal(beforeJSON, afterJSON) {
			t.Fatalf("invalid batch %s mutated state", bad.BatchID)
		}
	}
	if n := len(eng.Batches()); n != 3 { // load, conf-a, down-4
		t.Fatalf("batch count = %d want 3 (failed batches must not be recorded)", n)
	}

	// Valid increase 4 -> 6: three temporary units on b (capacity 3).
	if _, err := eng.Apply(pilot.BatchRequest{
		BatchID: "up-6",
		Ops:     []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 6, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}}},
	}); err != nil {
		t.Fatal(err)
	}
	st = eng.State()
	if confOf(st, "o", "a") != 3 || tempOf(st, "o", "b") != 3 {
		t.Fatalf("after increase: conf/a=%d temp/b=%d", confOf(st, "o", "a"), tempOf(st, "o", "b"))
	}
	if ss := slotStatus(st, "b"); ss.Used != 3 || ss.Free != 0 {
		t.Fatalf("slot b = %+v", ss)
	}
}

func lineOfSafe(st pilot.State, o, s string) pilot.AllocationLine {
	l, _ := lineOf(st, o, s)
	return l
}

// ---------- acceptance scenario 3: capacity recovery after cancellation ----------

func TestCancelRecoversCapacity(t *testing.T) {
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1},
		Orders: []pilot.OrderInput{
			{ID: "occ", Units: 1, Compatible: []string{"a"}},
			{ID: "wait", Units: 1, Compatible: []string{"a"}},
		},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	st := eng.State()
	if tempOf(st, "occ", "a") != 1 || orderStatus(st, "wait").UnmetUnits != 1 {
		t.Fatal("setup: occ should hold a and wait should be unmet")
	}

	rec, err := eng.Apply(pilot.BatchRequest{
		BatchID: "cancel-occ",
		Ops:     []pilot.Op{{Type: "cancel_order", OrderID: "occ"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	st = eng.State()
	if os_ := orderStatus(st, "occ"); os_.Status != "cancelled" || os_.Active {
		t.Fatalf("occ status = %+v", os_)
	}
	if tempOf(st, "wait", "a") != 1 {
		t.Fatalf("wait/a = %d want 1 (capacity recovered and reassigned)", tempOf(st, "wait", "a"))
	}
	if tempOf(st, "occ", "a") != 0 {
		t.Fatal("cancelled order still has allocation")
	}
	if ss := slotStatus(st, "a"); ss.Used != 1 || ss.Free != 0 || ss.TemporaryUsed != 1 {
		t.Fatalf("slot a after cancel = %+v", ss)
	}
	if os_ := orderStatus(st, "wait"); os_.UnmetUnits != 0 || os_.Status != "fulfilled" {
		t.Fatalf("wait status = %+v", os_)
	}
	if rec.GroupsTraversed != 1 || rec.GroupsReallocated != 1 {
		t.Fatalf("groups = %d/%d", rec.GroupsTraversed, rec.GroupsReallocated)
	}
	if _, ok := findChange(rec, "occ", "a", "temporary"); !ok {
		t.Fatal("missing removal change for occ/a")
	}
	if _, ok := findChange(rec, "wait", "a", "temporary"); !ok {
		t.Fatal("missing addition change for wait/a")
	}
}

func TestCancelConfirmedRejectedAndCapacityStays(t *testing.T) {
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1},
		Orders:   []pilot.OrderInput{{ID: "occ", Units: 1, Compatible: []string{"a"}}},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Apply(pilot.BatchRequest{
		BatchID: "c1",
		Ops:     []pilot.Op{{Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "occ", SlotID: "a", Units: 1}}}},
	}); err != nil {
		t.Fatal(err)
	}
	before := eng.State()
	_, err := eng.Apply(pilot.BatchRequest{
		BatchID: "cancel-occ",
		Ops:     []pilot.Op{{Type: "cancel_order", OrderID: "occ"}},
	})
	assertValidationError(t, err)
	after := eng.State()
	if !reflect.DeepEqual(edgeAllocMap(before), edgeAllocMap(after)) {
		t.Fatal("state allocation changed after rejecting cancel of confirmed order")
	}
	if confOf(after, "occ", "a") != 1 {
		t.Fatal("confirmed allocation not retained")
	}
}

// ---------- large data: many incompatible groups, incremental == full ----------

func buildLargeDoc(k int) pilot.InitialDoc {
	rnd := rand.New(rand.NewSource(99173))
	doc := pilot.InitialDoc{Capacity: map[string]int{}}
	var orders []pilot.OrderInput
	for g := 0; g < k; g++ {
		gp := fmt.Sprintf("g%03d", g)
		for s := 0; s < 4; s++ {
			doc.Capacity[gp+"-s"+strconv.Itoa(s)] = 1 + rnd.Intn(5)
		}
		for o := 0; o < 5; o++ {
			id := gp + "-o" + strconv.Itoa(o)
			var compat []string
			if o == 0 {
				for s := 0; s < 4; s++ {
					compat = append(compat, gp+"-s"+strconv.Itoa(s))
				}
			} else {
				for s := 0; s < 4; s++ {
					if rnd.Intn(2) == 0 {
						compat = append(compat, gp+"-s"+strconv.Itoa(s))
					}
				}
				if len(compat) == 0 {
					compat = []string{gp + "-s" + strconv.Itoa(rnd.Intn(4))}
				}
			}
			oi := pilot.OrderInput{ID: id, Units: 1 + rnd.Intn(4), Compatible: compat}
			if rnd.Intn(4) == 0 {
				oi.Priority = pilot.PriorityHigh
			}
			oi.Cost = map[string]int{}
			for _, sid := range compat {
				oi.Cost[sid] = rnd.Intn(6)
			}
			orders = append(orders, oi)
		}
	}
	// One hand-built chain group, fully incompatible with every noise group.
	doc.Capacity["t-s1"] = 1
	doc.Capacity["t-s2"] = 1
	doc.Capacity["t-s3"] = 1
	orders = append(orders,
		pilot.OrderInput{ID: "t-old1", Units: 1, Compatible: []string{"t-s1", "t-s2"}},
		pilot.OrderInput{ID: "t-old2", Units: 1, Compatible: []string{"t-s2", "t-s3"}},
	)
	doc.Orders = orders
	return doc
}

func bumpOrderBatch(doc pilot.InitialDoc, id string, newUnits int, bid string) pilot.BatchRequest {
	for _, o := range doc.Orders {
		if o.ID == id {
			cp := o
			cp.Units = newUnits
			return pilot.BatchRequest{BatchID: bid, Ops: []pilot.Op{{Type: "upsert_order", Order: &cp}}}
		}
	}
	panic("order not found: " + id)
}

func TestLargeMultiGroupIncrementalEqualsFull(t *testing.T) {
	const K = 64
	doc := buildLargeDoc(K)
	eng := pilot.NewEngine()
	loadRec, err := eng.Reset(doc)
	if err != nil {
		t.Fatal(err)
	}
	wantGroups := K + 1 // K noise groups + target chain group
	if loadRec.GroupsTotal != wantGroups || loadRec.GroupsTraversed != wantGroups {
		t.Fatalf("load groups total/traversed = %d/%d want %d", loadRec.GroupsTotal, loadRec.GroupsTraversed, wantGroups)
	}
	st0 := eng.State()

	// Update one order in the target chain group: old1 demand 1 -> 2, which
	// forces the chain reconfiguration (old1 takes s1+s2, old2 moves to s3).
	rec, err := eng.Apply(bumpOrderBatch(doc, "t-old1", 2, "upd-target"))
	if err != nil {
		t.Fatal(err)
	}
	if rec.GroupsTotal != wantGroups {
		t.Fatalf("GroupsTotal=%d want %d", rec.GroupsTotal, wantGroups)
	}
	if rec.GroupsTraversed != 1 {
		t.Fatalf("GroupsTraversed=%d want 1 (must not scan %d unrelated groups)", rec.GroupsTraversed, wantGroups-1)
	}
	if rec.GroupsReallocated != 1 {
		t.Fatalf("GroupsReallocated=%d want 1", rec.GroupsReallocated)
	}
	var traversedID string
	for _, g := range rec.Groups {
		if g.Traversed {
			traversedID = g.GroupID
			if !contains(g.Orders, "t-old1") {
				t.Fatalf("traversed group %s does not contain updated order", g.GroupID)
			}
		}
	}
	if traversedID != "group:t-old1" {
		t.Fatalf("traversed group id = %q want group:t-old1", traversedID)
	}

	stInc := eng.State()
	// Target chain result.
	if tempOf(stInc, "t-old1", "t-s1") != 1 || tempOf(stInc, "t-old1", "t-s2") != 1 {
		t.Fatalf("target old1 plan wrong: %v", tempEdges(stInc))
	}
	if tempOf(stInc, "t-old2", "t-s3") != 1 {
		t.Fatalf("target old2 should move to t-s3: %v", tempEdges(stInc))
	}

	// The incremental result must equal a full recomputation exactly.
	start := time.Now()
	stFull := eng.RecomputeAll()
	fullDur := time.Since(start)
	if !reflect.DeepEqual(edgeAllocMap(stInc), edgeAllocMap(stFull)) {
		t.Fatalf("incremental allocations differ from full recompute\ninc=%v\nfull=%v",
			edgeAllocMap(stInc), edgeAllocMap(stFull))
	}
	if !reflect.DeepEqual(stInc.Scores, stFull.Scores) {
		t.Fatalf("scores differ: inc=%+v full=%+v", stInc.Scores, stFull.Scores)
	}

	// Unrelated noise groups must be byte-identical to the initial load
	// (their cached plans were reused, not recomputed).
	beforeEdges := edgeAllocMap(st0)
	afterEdges := edgeAllocMap(stInc)
	for k, v := range beforeEdges {
		if len(k[0]) >= 4 && k[0][:4] == "g000" { // g000* noise group
			if afterEdges[k] != v {
				t.Fatalf("unrelated group edge %v changed: before=%v after=%v", k, v, afterEdges[k])
			}
		}
	}

	// Update several different noise groups one at a time: each update
	// traverses exactly one group and still matches full recompute.
	for i, gid := range []string{"g003-o2", "g017-o0", "g063-o4"} {
		req := bumpOrderBatch(doc, gid, 99, fmt.Sprintf("upd-noise-%d", i))
		r, err := eng.Apply(req)
		if err != nil {
			t.Fatalf("update %s: %v", gid, err)
		}
		if r.GroupsTraversed != 1 || r.GroupsReallocated > 1 {
			t.Fatalf("update %s traversed/realloc = %d/%d", gid, r.GroupsTraversed, r.GroupsReallocated)
		}
		snap := eng.State()
		full := eng.RecomputeAll()
		if !reflect.DeepEqual(edgeAllocMap(snap), edgeAllocMap(full)) {
			t.Fatalf("after update %s incremental != full recompute", gid)
		}
	}
	t.Logf("large case K=%d groups, orders=%d: target update traversed=1 reallocated=1; full recompute of all groups took %s",
		K, len(doc.Orders), fullDur)
}

// ---------- determinism across independent runs ----------

func TestDeterministicAcrossEngines(t *testing.T) {
	run := func() []byte {
		eng := pilot.NewEngine()
		if _, err := eng.Reset(chainDoc()); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.Apply(pilot.BatchRequest{BatchID: "arrive", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "new1", Units: 1, Compatible: []string{"s1"}}}}}); err != nil {
			t.Fatal(err)
		}
		if _, err := eng.Apply(pilot.BatchRequest{BatchID: "confirm", Ops: []pilot.Op{{Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "old1", SlotID: "s2", Units: 1}}}}}); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(eng.State())
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	a := run()
	b := run()
	if !bytes.Equal(a, b) {
		t.Fatalf("two identical runs produced different state JSON\n%s\nvs\n%s", a, b)
	}
}

func contains(xs []string, want string) bool {
	for _, x := range xs {
		if x == want {
			return true
		}
	}
	return false
}

// ---------- incremental topology transitions: merge / split ----------

func TestGroupMergeViaCompatibilityUpdate(t *testing.T) {
	// Two independent groups: G1={o1,a}, G2={o2,b,c}. Before the update
	// each order uses its first/cheapest declared edge. Updating o1 to also
	// list b merges the groups; the cost layer then reshuffles across the
	// former boundary (o1 -> b cheap, o2 -> c).
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1, "b": 1, "c": 1},
		Orders: []pilot.OrderInput{
			{ID: "o1", Units: 1, Compatible: []string{"a"}},
			{ID: "o2", Units: 1, Compatible: []string{"b", "c"}, Cost: map[string]int{"b": 0, "c": 1}},
		},
	}
	eng := pilot.NewEngine()
	load, err := eng.Reset(doc)
	if err != nil {
		t.Fatal(err)
	}
	if load.GroupsTotal != 2 {
		t.Fatalf("load groups=%d want 2", load.GroupsTotal)
	}
	st := eng.State()
	if tempOf(st, "o1", "a") != 1 || tempOf(st, "o2", "b") != 1 {
		t.Fatalf("pre-merge plan wrong: o1/a=%d o2/b=%d", tempOf(st, "o1", "a"), tempOf(st, "o2", "b"))
	}

	rec, err := eng.Apply(pilot.BatchRequest{
		BatchID: "merge-o1",
		Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{
			ID: "o1", Units: 1, Compatible: []string{"a", "b"},
			Cost: map[string]int{"a": 100, "b": 1},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.GroupsTotal != 1 || rec.GroupsTraversed != 1 || rec.GroupsReallocated != 1 {
		t.Fatalf("merge report total/traversed/realloc=%d/%d/%d want 1/1/1",
			rec.GroupsTotal, rec.GroupsTraversed, rec.GroupsReallocated)
	}
	stInc := eng.State()
	if tempOf(stInc, "o1", "b") != 1 || tempOf(stInc, "o1", "a") != 0 {
		t.Fatalf("after merge o1 should move a->b: %+v", tempEdges(stInc))
	}
	if tempOf(stInc, "o2", "c") != 1 || tempOf(stInc, "o2", "b") != 0 {
		t.Fatalf("after merge o2 should move b->c: %+v", tempEdges(stInc))
	}
	if !reflect.DeepEqual(edgeAllocMap(stInc), edgeAllocMap(eng.RecomputeAll())) {
		t.Fatal("merge incremental result != full recompute")
	}
	assertOracleMatches(t, pilot.InitialDoc{
		Capacity: map[string]int{"a": 1, "b": 1, "c": 1},
		Orders: []pilot.OrderInput{
			{ID: "o1", Units: 1, Compatible: []string{"a", "b"}, Cost: map[string]int{"a": 100, "b": 1}},
			{ID: "o2", Units: 1, Compatible: []string{"b", "c"}, Cost: map[string]int{"b": 0, "c": 1}},
		},
	}, stInc)
}

func TestGroupSplitViaCancellation(t *testing.T) {
	// leafA-a and leafB-b are linked only through bridge. Cancelling bridge
	// splits one component into two groups; the leaf allocations survive.
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1, "b": 1},
		Orders: []pilot.OrderInput{
			{ID: "leafA", Units: 1, Compatible: []string{"a"}},
			{ID: "leafB", Units: 1, Compatible: []string{"b"}},
			{ID: "bridge", Units: 1, Compatible: []string{"a", "b"}},
		},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	rec, err := eng.Apply(pilot.BatchRequest{
		BatchID: "cancel-bridge",
		Ops:     []pilot.Op{{Type: "cancel_order", OrderID: "bridge"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if rec.GroupsTotal != 2 || rec.GroupsTraversed != 2 {
		t.Fatalf("split report total/traversed=%d/%d want 2/2", rec.GroupsTotal, rec.GroupsTraversed)
	}
	st := eng.State()
	if tempOf(st, "leafA", "a") != 1 || tempOf(st, "leafB", "b") != 1 {
		t.Fatalf("leaf plans after split wrong: %+v", tempEdges(st))
	}
	if orderStatus(st, "bridge").Status != "cancelled" {
		t.Fatal("bridge not cancelled")
	}
	if !reflect.DeepEqual(edgeAllocMap(st), edgeAllocMap(eng.RecomputeAll())) {
		t.Fatal("split incremental result != full recompute")
	}
}

func TestSlotCapacityCannotShrinkBelowConfirmed(t *testing.T) {
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 2},
		Orders:   []pilot.OrderInput{{ID: "o", Units: 2, Compatible: []string{"a"}}},
	}
	eng := pilot.NewEngine()
	if _, err := eng.Reset(doc); err != nil {
		t.Fatal(err)
	}
	if _, err := eng.Apply(pilot.BatchRequest{BatchID: "c", Ops: []pilot.Op{{
		Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "o", SlotID: "a", Units: 2}},
	}}}); err != nil {
		t.Fatal(err)
	}
	before := eng.State()
	_, err := eng.Apply(pilot.BatchRequest{BatchID: "shrink", Ops: []pilot.Op{{
		Type: "upsert_slot", Slot: &pilot.SlotInput{ID: "a", Capacity: 1},
	}}})
	assertValidationError(t, err)
	after := eng.State()
	if !reflect.DeepEqual(edgeAllocMap(before), edgeAllocMap(after)) {
		t.Fatal("slot capacity shrink below confirmed mutated state")
	}
	// Raising capacity is accepted and recorded.
	rec, err := eng.Apply(pilot.BatchRequest{BatchID: "grow", Ops: []pilot.Op{{
		Type: "upsert_slot", Slot: &pilot.SlotInput{ID: "a", Capacity: 4},
	}}})
	if err != nil {
		t.Fatal(err)
	}
	if rec.GroupsTraversed != 1 {
		t.Fatalf("capacity update traversed=%d want 1", rec.GroupsTraversed)
	}
	if ss := slotStatus(eng.State(), "a"); ss.Capacity != 4 || ss.ConfirmedUsed != 2 {
		t.Fatalf("slot status = %+v", ss)
	}
}
