// Command demo runs the synthetic acceptance narrative end-to-end against
// the pilot engine:
//
//  1. exhaustive brute-force cross-check on small instances;
//  2. the three required acceptance scenarios (reallocation chain,
//     change after confirmation, capacity recovery after cancellation);
//  3. a large multi-group dataset proving one order update traverses only
//     its own group and equals a full recomputation;
//  4. an HTTP-layer smoke test (in-process, plus a live loopback server
//     when the environment permits binding).
//
// It exits non-zero if any invariant check fails. All data is synthesized.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"time"

	pilot "example.com/service-pilot/s06"
	"example.com/service-pilot/s06/internal/api"
	"example.com/service-pilot/s06/internal/oracle"
)

var failures int

func check(ok bool, format string, args ...any) {
	if ok {
		fmt.Printf("  PASS  %s\n", fmt.Sprintf(format, args...))
	} else {
		failures++
		fmt.Printf("  FAIL  %s\n", fmt.Sprintf(format, args...))
	}
}

func main() {
	fmt.Println("==============================================================")
	fmt.Println(" pilot-allocation 合成验收演示 (Go service, stdlib only)")
	fmt.Println("==============================================================")

	section1Oracle()
	section2Chain()
	section3Confirm()
	section4Cancel()
	section5LargeGroups()
	section6HTTP()

	fmt.Println("--------------------------------------------------------------")
	if failures == 0 {
		fmt.Println(" 全部检查通过 (all checks passed)")
		return
	}
	fmt.Printf(" %d 项检查失败 (%d checks failed)\n", failures, failures)
	os.Exit(1)
}

// ---------- section 1: brute-force oracle ----------

func section1Oracle() {
	fmt.Println("\n[1] 小数据穷举核对三层目标与确定性输出")
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1, "b": 1, "c": 2},
		Orders: []pilot.OrderInput{
			{ID: "high-1", Priority: pilot.PriorityHigh, Units: 2, Compatible: []string{"a", "b"}, Cost: map[string]int{"a": 4, "b": 1}},
			{ID: "normal-1", Units: 2, Compatible: []string{"b", "c"}, Cost: map[string]int{"b": 2, "c": 1}},
			{ID: "fixed-1", Units: 1, Compatible: []string{"a"}},
		},
	}
	eng := pilot.NewEngine()
	rec, err := eng.Reset(doc)
	must(err)
	st := eng.State()
	want := oracle.Solve(toOracle(doc, st))
	fmt.Printf("  穷举枚举 %d 个可行分配向量; 引擎目标 H=%d N=%d cost=%d\n",
		want.Explored, st.Scores.HighFulfilled, st.Scores.NormalFulfilled, st.Scores.TotalCost)
	check(st.Scores.HighFulfilled == want.HighFulfilled, "高优先级满足件数 = 穷举最优 (%d)", want.HighFulfilled)
	check(st.Scores.NormalFulfilled == want.NormalFulfilled, "普通订单满足件数 = 穷举最优 (%d)", want.NormalFulfilled)
	check(st.Scores.TotalCost == want.TotalCost, "总调拨成本 = 穷举最优 (%d)", want.TotalCost)
	match := true
	for _, o := range doc.Orders {
		for _, sid := range o.Compatible {
			if tempOf(st, o.ID, sid) != want.Temp[oracle.Key{Order: o.ID, Slot: sid}] {
				match = false
			}
		}
	}
	check(match, "逐边分配(含业务ID同序平局裁决)与穷举典范解完全一致")
	printAllocations(st)
	_ = rec
}

// ---------- section 2: reallocation chain ----------

func section2Chain() {
	fmt.Println("\n[2] 验收: 改配链 (新到单一来源订单挤动未确认订单链)")
	eng := pilot.NewEngine()
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"s1": 1, "s2": 1, "s3": 1},
		Orders: []pilot.OrderInput{
			{ID: "old1", Units: 1, Compatible: []string{"s1", "s2"}},
			{ID: "old2", Units: 1, Compatible: []string{"s2", "s3"}},
		},
	}
	must0(eng.Reset(doc))
	fmt.Println("  初始方案 (B0001):")
	printAllocations(eng.State())

	rec, err := eng.Apply(pilot.BatchRequest{
		BatchID: "B-arrive",
		Ops:     []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "new1", Units: 1, Compatible: []string{"s1"}}}},
	})
	must(err)
	st := eng.State()
	fmt.Println("  新到 new1 仅兼容 s1 后 (B-arrive):")
	printAllocations(st)
	check(tempOf(st, "new1", "s1") == 1, "new1 -> s1 (唯一来源)")
	check(tempOf(st, "old1", "s2") == 1 && tempOf(st, "old1", "s1") == 0, "old1 由 s1 改配到 s2")
	check(tempOf(st, "old2", "s3") == 1 && tempOf(st, "old2", "s2") == 0, "old2 由 s2 改配到 s3 (链式改配)")
	check(rec.GroupsTraversed == 1 && rec.GroupsReallocated == 1,
		"分组报告: 遍历 %d 组, 改配 %d 组 (总 %d 组)", rec.GroupsTraversed, rec.GroupsReallocated, rec.GroupsTotal)
	check(allTempBatch(st, "B-arrive"), "所有临时分配均归因到提交批 B-arrive")
}

// ---------- section 3: change after confirmation ----------

func section3Confirm() {
	fmt.Println("\n[3] 验收: 确认后变更 (已确认不可移动, 校验已确认约束, 整笔无效保留旧版)")
	eng := pilot.NewEngine()
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 3, "b": 3},
		Orders:   []pilot.OrderInput{{ID: "o", Units: 5, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}},
	}
	must0(eng.Reset(doc))
	must1(eng.Apply(pilot.BatchRequest{BatchID: "B-confirm", Ops: []pilot.Op{{Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "o", SlotID: "a", Units: 3}}}}}))
	st := eng.State()
	fmt.Println("  装车确认 o/a=3 后:")
	printAllocations(st)
	check(confOf(st, "o", "a") == 3 && tempOf(st, "o", "b") == 2, "确认 3 件锁定在 a; 剩余 2 件临时在 b")

	must1(eng.Apply(pilot.BatchRequest{BatchID: "B-down", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 4, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}}}}))
	st = eng.State()
	check(confOf(st, "o", "a") == 3 && lineBatch(st, "o", "a") == "B-confirm", "需求降到 4 (>= 已确认 3): 已确认分配原样保留")
	check(tempOf(st, "o", "b") == 1, "剩余需求重算为 b 上 1 件临时分配")

	before, _ := json.Marshal(eng.State())
	_, err := eng.Apply(pilot.BatchRequest{BatchID: "B-bad", Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "o", Units: 2, Priority: pilot.PriorityHigh, Compatible: []string{"a", "b"}}}}})
	check(err != nil, "需求 2 < 已确认 3 的更新被拒绝: %v", err)
	after, _ := json.Marshal(eng.State())
	check(bytes.Equal(before, after), "整笔无效后状态与版本完全保留")
	check(len(eng.Batches()) == 3, "失败批次不写入历史 (当前 %d 批)", len(eng.Batches()))
}

// ---------- section 4: cancellation capacity recovery ----------

func section4Cancel() {
	fmt.Println("\n[4] 验收: 撤销后的容量恢复")
	eng := pilot.NewEngine()
	doc := pilot.InitialDoc{
		Capacity: map[string]int{"a": 1},
		Orders: []pilot.OrderInput{
			{ID: "occ", Units: 1, Compatible: []string{"a"}},
			{ID: "wait", Units: 1, Compatible: []string{"a"}},
		},
	}
	must0(eng.Reset(doc))
	st := eng.State()
	fmt.Printf("  撤销前: occ/a=%d, wait 未满足=%d\n", tempOf(st, "occ", "a"), orderUnmet(st, "wait"))
	must1(eng.Apply(pilot.BatchRequest{BatchID: "B-cancel", Ops: []pilot.Op{{Type: "cancel_order", OrderID: "occ"}}}))
	st = eng.State()
	fmt.Println("  撤销 occ 后:")
	printAllocations(st)
	check(tempOf(st, "wait", "a") == 1, "释放的 a 容量立即分配给等待订单 wait")
	check(orderStatus(st, "occ").Status == "cancelled", "occ 标记为 cancelled")
	check(slotFree(st, "a") == 0 && slotUsed(st, "a") == 1, "仓位 a 占用仍为 1 (容量被复用, 无泄漏)")

	// Cancelling an order carrying confirmed units is rejected.
	eng2 := pilot.NewEngine()
	must0(eng2.Reset(pilot.InitialDoc{Capacity: map[string]int{"a": 1}, Orders: []pilot.OrderInput{{ID: "o", Units: 1, Compatible: []string{"a"}}}}))
	must1(eng2.Apply(pilot.BatchRequest{BatchID: "c", Ops: []pilot.Op{{Type: "confirm", Items: []pilot.ConfirmItem{{OrderID: "o", SlotID: "a", Units: 1}}}}}))
	_, err := eng2.Apply(pilot.BatchRequest{BatchID: "x", Ops: []pilot.Op{{Type: "cancel_order", OrderID: "o"}}})
	check(err != nil, "带已确认分配的订单撤销被拒绝 (已确认约束)")
}

// ---------- section 5: large multi-group locality ----------

func section5LargeGroups() {
	const K = 128
	doc := buildLargeDoc(K)
	eng := pilot.NewEngine()
	loadRec, err := eng.Reset(doc)
	must(err)
	fmt.Printf("\n[5] 大数据: %d 个互不兼容交易分组, %d 个订单, %d 个仓位\n",
		loadRec.GroupsTotal, len(doc.Orders), len(doc.Capacity)+len(doc.Slots))
	fmt.Printf("  初始全量求解: 遍历 %d 组, 耗时见下\n", loadRec.GroupsTraversed)

	t0 := time.Now()
	st0 := eng.State()
	_ = st0
	loadDur := time.Since(t0)

	// Update one order in the dedicated target chain group.
	req := bumpDoc(doc, "t-old1", 2, "B-large-upd")
	t1 := time.Now()
	rec, err := eng.Apply(req)
	incDur := time.Since(t1)
	must(err)
	stInc := eng.State()

	t2 := time.Now()
	stFull := eng.RecomputeAll()
	fullDur := time.Since(t2)

	fmt.Printf("  更新 t-old1 (需求 1->2): 报告总组数=%d 实际遍历=%d 改配=%d\n",
		rec.GroupsTotal, rec.GroupsTraversed, rec.GroupsReallocated)
	fmt.Printf("  耗时: 增量更新(含求解受影响组)=%s ; 全量重算=%s (本次演示中取状态/重算计时)\n", incDur.Round(time.Microsecond), fullDur.Round(time.Microsecond))
	check(rec.GroupsTraversed == 1, "只遍历被更新订单所在的 1 个分组, 不逐个扫描 %d 个不相干分组", rec.GroupsTotal-1)
	check(rec.GroupsReallocated == 1, "受影响分组发生改配")
	check(tempOf(stInc, "t-old1", "t-s1") == 1 && tempOf(stInc, "t-old1", "t-s2") == 1 && tempOf(stInc, "t-old2", "t-s3") == 1,
		"目标链结果正确 (t-old1 占 s1+s2, t-old2 移到 s3)")
	check(allocEqual(stInc, stFull), "增量结果与全量重算逐边完全相等")
	check(stInc.Scores == stFull.Scores, "增量与全量的三层目标分数一致")

	// Update a second, arbitrary noise group and re-prove equivalence.
	req2 := bumpDoc(doc, "g042-o3", 7, "B-large-upd2")
	rec2, err := eng.Apply(req2)
	must(err)
	check(rec2.GroupsTraversed == 1, "第二次更新 g042-o3 同样只遍历 1 组")
	check(allocEqual(eng.State(), eng.RecomputeAll()), "第二次更新后增量仍等于全量重算")
	fmt.Printf("  (初始状态快照构建计时 %s; load 批记录耗时不计入)\n", loadDur.Round(time.Microsecond))
}

// ---------- section 6: HTTP smoke ----------

func section6HTTP() {
	fmt.Println("\n[6] HTTP 服务冒烟 (JSON API)")
	eng := pilot.NewEngine()
	h := api.New(eng).Handler()

	doc := pilot.InitialDoc{Capacity: map[string]int{"a": 1, "b": 1}, Orders: []pilot.OrderInput{
		{ID: "fixed", Units: 1, Compatible: []string{"a"}},
		{ID: "flexible", Units: 1, Compatible: []string{"a", "b"}},
	}}
	code, _ := serveJSON(h, "POST", "/v1/reset", doc)
	check(code == 200, "POST /v1/reset -> 200 (got %d)", code)
	code, state := serveState(h, "GET", "/v1/state", nil)
	check(code == 200 && state.Scores.NormalFulfilled == 2, "GET /v1/state -> 200, 满足 2 件")

	bad := pilot.BatchRequest{Ops: []pilot.Op{{Type: "upsert_order", Order: &pilot.OrderInput{ID: "fixed", Units: 0, Compatible: []string{"a"}}}}}
	code, _ = serveJSON(h, "POST", "/v1/batches", bad)
	check(code == 422, "非法批次 -> 422 (got %d)", code)

	code, rec := serveBatch(h, "GET", "/v1/batches/B0001")
	check(code == 200 && rec.BatchID == "B0001", "GET /v1/batches/B0001 -> 200")

	// Live loopback listener if the environment permits binding.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fmt.Printf("  SKIP  实时回环监听不可用 (%v); 处理器级冒烟已覆盖路由与 JSON\n", err)
		return
	}
	defer ln.Close()
	srv := &http.Server{Handler: h}
	go srv.Serve(ln)
	defer srv.Close()
	resp, err := http.Get("http://" + ln.Addr().String() + "/healthz")
	if err != nil {
		check(false, "live GET /healthz: %v", err)
		return
	}
	defer resp.Body.Close()
	check(resp.StatusCode == 200, "实时 HTTP 服务 GET /healthz -> 200 at %s", ln.Addr())
}

// ---------- demo helpers ----------

func must(err error) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "fatal: %v\n", err)
		os.Exit(2)
	}
}

func must0(_ *pilot.BatchRecord, err error) { must(err) }
func must1(_ *pilot.BatchRecord, err error) { must(err) }

func tempOf(st pilot.State, o, s string) int {
	for _, l := range st.Lines {
		if l.OrderID == o && l.SlotID == s {
			return l.TemporaryUnits
		}
	}
	return 0
}

func confOf(st pilot.State, o, s string) int {
	for _, l := range st.Lines {
		if l.OrderID == o && l.SlotID == s {
			return l.ConfirmedUnits
		}
	}
	return 0
}

func lineBatch(st pilot.State, o, s string) string {
	for _, l := range st.Lines {
		if l.OrderID == o && l.SlotID == s {
			if l.TemporaryUnits > 0 {
				return l.TemporaryBatchID
			}
			return l.ConfirmedBatchID
		}
	}
	return ""
}

func orderUnmet(st pilot.State, id string) int {
	for _, o := range st.Orders {
		if o.ID == id {
			return o.UnmetUnits
		}
	}
	return -1
}

func orderStatus(st pilot.State, id string) pilot.OrderStatus {
	for _, o := range st.Orders {
		if o.ID == id {
			return o
		}
	}
	return pilot.OrderStatus{}
}

func slotUsed(st pilot.State, id string) int {
	for _, s := range st.Slots {
		if s.ID == id {
			return s.Used
		}
	}
	return -1
}

func slotFree(st pilot.State, id string) int {
	for _, s := range st.Slots {
		if s.ID == id {
			return s.Free
		}
	}
	return -1
}

func allTempBatch(st pilot.State, bid string) bool {
	for _, a := range st.Allocations {
		if a.State == "temporary" && a.BatchID != bid {
			return false
		}
	}
	return true
}

func printAllocations(st pilot.State) {
	for _, l := range st.Lines {
		parts := ""
		if l.ConfirmedUnits > 0 {
			parts += fmt.Sprintf("  已确认 %d@%s(%s批)", l.ConfirmedUnits, l.SlotID, l.ConfirmedBatchID)
		}
		if l.TemporaryUnits > 0 {
			parts += fmt.Sprintf("  临时 %d@%s(%s批)", l.TemporaryUnits, l.SlotID, l.TemporaryBatchID)
		}
		fmt.Printf("    %-12s ->%s\n", l.OrderID, parts)
	}
	for _, o := range st.Orders {
		if o.Status == "unmet" || o.Status == "partial" {
			fmt.Printf("    %-12s 未满足 %d 件 (%s)\n", o.ID, o.UnmetUnits, o.Status)
		}
	}
}

func toOracle(doc pilot.InitialDoc, st pilot.State) oracle.Problem {
	p := oracle.Problem{Confirmed: map[oracle.Key]int{}}
	for _, o := range doc.Orders {
		spec := oracle.OrderSpec{ID: o.ID, High: o.Priority == pilot.PriorityHigh, Units: o.Units, Compatible: append([]string(nil), o.Compatible...), Cost: map[string]int{}}
		for k, v := range o.Cost {
			spec.Cost[k] = v
		}
		p.Orders = append(p.Orders, spec)
	}
	for id, c := range doc.Capacity {
		p.Slots = append(p.Slots, oracle.SlotSpec{ID: id, Capacity: c})
	}
	for _, l := range st.Lines {
		if l.ConfirmedUnits > 0 {
			p.Confirmed[oracle.Key{Order: l.OrderID, Slot: l.SlotID}] = l.ConfirmedUnits
		}
	}
	return p
}

func allocEqual(a, b pilot.State) bool {
	ma := map[[2]string][2]int{}
	mb := map[[2]string][2]int{}
	for _, l := range a.Lines {
		ma[[2]string{l.OrderID, l.SlotID}] = [2]int{l.ConfirmedUnits, l.TemporaryUnits}
	}
	for _, l := range b.Lines {
		mb[[2]string{l.OrderID, l.SlotID}] = [2]int{l.ConfirmedUnits, l.TemporaryUnits}
	}
	if len(ma) != len(mb) {
		return false
	}
	for k, v := range ma {
		if mb[k] != v {
			return false
		}
	}
	return true
}

func serveJSON(h http.Handler, method, path string, body any) (int, map[string]any) {
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(method, path, bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var out map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &out)
	return rec.Code, out
}

func serveState(h http.Handler, method, path string, body any) (int, pilot.State) {
	var rdr *bytes.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rdr = bytes.NewReader(b)
	} else {
		rdr = bytes.NewReader(nil)
	}
	req := httptest.NewRequest(method, path, rdr)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var st pilot.State
	_ = json.Unmarshal(rec.Body.Bytes(), &st)
	return rec.Code, st
}

func serveBatch(h http.Handler, method, path string) (int, pilot.BatchRecord) {
	req := httptest.NewRequest(method, path, nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var br pilot.BatchRecord
	_ = json.Unmarshal(rec.Body.Bytes(), &br)
	return rec.Code, br
}

func buildLargeDoc(k int) pilot.InitialDoc {
	// Deterministic LCG (no random seed dependence across runs beyond the
	// fixed constants; math/rand with a fixed source is deterministic too).
	rnd := newLCG(99173)
	doc := pilot.InitialDoc{Capacity: map[string]int{}}
	var orders []pilot.OrderInput
	for g := 0; g < k; g++ {
		gp := fmt.Sprintf("g%03d", g)
		for s := 0; s < 4; s++ {
			doc.Capacity[gp+"-s"+itoa(s)] = 1 + rnd.Intn(5)
		}
		for o := 0; o < 5; o++ {
			id := gp + "-o" + itoa(o)
			var compat []string
			if o == 0 {
				for s := 0; s < 4; s++ {
					compat = append(compat, gp+"-s"+itoa(s))
				}
			} else {
				for s := 0; s < 4; s++ {
					if rnd.Intn(2) == 0 {
						compat = append(compat, gp+"-s"+itoa(s))
					}
				}
				if len(compat) == 0 {
					compat = []string{gp + "-s" + itoa(rnd.Intn(4))}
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

func bumpDoc(doc pilot.InitialDoc, id string, units int, bid string) pilot.BatchRequest {
	for _, o := range doc.Orders {
		if o.ID == id {
			cp := o
			cp.Units = units
			return pilot.BatchRequest{BatchID: bid, Ops: []pilot.Op{{Type: "upsert_order", Order: &cp}}}
		}
	}
	panic("order not found: " + id)
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var b [20]byte
	i := len(b)
	for n > 0 {
		i--
		b[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		b[i] = '-'
	}
	return string(b[i:])
}

// lcg is a tiny deterministic pseudo-random generator (Numerical Recipes
// constants) so the demo needs no math/rand import quirks.
type lcg struct{ state uint64 }

func newLCG(seed uint64) *lcg { return &lcg{state: seed} }

func (l *lcg) next() uint64 {
	l.state = l.state*6364136223846793005 + 1442695040888963407
	return l.state
}

func (l *lcg) Uint64() uint64 { return l.next() }

func (l *lcg) Intn(n int) int { return int(l.next() % uint64(n)) }
