// Package pilot implements a local allocation service for an emergency
// repair-parts supplier.
//
// The service keeps slot capacities per committed version, accepts atomic
// batches of order arrivals / demand updates / cancellations / loading
// confirmations, and solves the allocation problem with a strict
// lexicographic objective:
//
//  1. maximize total units fulfilled for high-priority orders;
//  2. then maximize total units fulfilled for normal-priority orders;
//  3. then minimize total transfer cost;
//  4. ties are resolved by the deterministic input order of business IDs
//     (earlier orders win), with a stable edge-level ordering afterwards.
//
// Confirmed (loading-checked) allocations are immutable: they are fixed
// flows that still consume live slot capacity. Every committed batch is
// atomic - a validation failure leaves the previous version untouched.
package pilot

import (
	"encoding/json"
	"fmt"
	"strings"
)

// Priority of an order. High-priority demand is optimized before normal.
type Priority int

const (
	PriorityNormal Priority = 0
	PriorityHigh   Priority = 1
)

// String returns the canonical wire representation.
func (p Priority) String() string {
	if p == PriorityHigh {
		return "high"
	}
	return "normal"
}

// MarshalJSON renders priorities as "high" / "normal".
func (p Priority) MarshalJSON() ([]byte, error) {
	return []byte(`"` + p.String() + `"`), nil
}

// UnmarshalJSON accepts "high"/"normal" plus a few tolerant aliases
// (H/N, 1/0, "urgent").
func (p *Priority) UnmarshalJSON(b []byte) error {
	s := strings.ToLower(strings.Trim(strings.TrimSpace(string(b)), `"`))
	switch s {
	case "high", "h", "1", "true", "urgent", "priority_high":
		*p = PriorityHigh
	case "normal", "n", "0", "false", "", "regular", "priority_normal":
		*p = PriorityNormal
	default:
		return fmt.Errorf("pilot: invalid priority %q", string(b))
	}
	return nil
}

// ParsePriority parses a priority string.
func ParsePriority(s string) (Priority, bool) {
	var p Priority
	if err := p.UnmarshalJSON([]byte(`"` + s + `"`)); err != nil {
		return PriorityNormal, false
	}
	return p, true
}

// Slot is a supply position (warehouse bin) with a fixed capacity for the
// current version.
type Slot struct {
	ID       string `json:"id"`
	Capacity int    `json:"capacity"`
}

// Order is a repair demand. Compatible lists the slot IDs that can supply
// it, in the order declared by the submission (used for stable tie-breaks).
// Cost maps a compatible slot ID to the per-unit transfer cost.
type Order struct {
	ID         string         `json:"id"`
	Priority   Priority       `json:"priority"`
	Units      int            `json:"units"`
	Compatible []string       `json:"compatible"`
	Cost       map[string]int `json:"cost,omitempty"`
	Active     bool           `json:"active"`
	Seq        int            `json:"seq"`
}

// OrderInput is the wire form of an order upsert / initial document.
type OrderInput struct {
	ID         string         `json:"id"`
	Priority   Priority       `json:"priority"`
	Units      int            `json:"units"`
	Compatible []string       `json:"compatible"`
	Cost       map[string]int `json:"cost,omitempty"`
	Costs      map[string]int `json:"costs,omitempty"` // alias for Cost
}

// SlotInput is the wire form of a slot capacity upsert.
type SlotInput struct {
	ID       string `json:"id"`
	Capacity int    `json:"capacity"`
}

// ConfirmItem confirms Units already-temporary units on one order/slot edge
// as loading-checked (immutable) allocation.
type ConfirmItem struct {
	OrderID string `json:"orderId"`
	SlotID  string `json:"slotId"`
	Units   int    `json:"units"`
}

// InitialDoc is the bootstrap document accepted by POST /v1/reset. It is
// exactly the shape of task/sample.json: a capacity map plus an ordered
// list of orders.
type InitialDoc struct {
	Capacity map[string]int `json:"capacity"`
	Slots    []SlotInput    `json:"slots,omitempty"`
	Orders   []OrderInput   `json:"orders"`
	BatchID  string         `json:"batchId,omitempty"`
	Note     string         `json:"note,omitempty"`
}

// Op is one atomic mutation inside a BatchRequest.
type Op struct {
	// Type is one of: upsert_order, cancel_order, confirm, upsert_slot.
	Type string `json:"type"`

	// Canonical payloads.
	Order   *OrderInput   `json:"order,omitempty"`
	Slot    *SlotInput    `json:"slot,omitempty"`
	OrderID string        `json:"orderId,omitempty"`
	Items   []ConfirmItem `json:"items,omitempty"`

	// Inline fields accepted for convenience / tolerant decoding.
	ID         string         `json:"id,omitempty"`
	Units      int            `json:"units,omitempty"`
	Priority   Priority       `json:"priority,omitempty"`
	Compatible []string       `json:"compatible,omitempty"`
	Cost       map[string]int `json:"cost,omitempty"`
	Costs      map[string]int `json:"costs,omitempty"`
	Capacity   int            `json:"capacity,omitempty"`
	SlotID     string         `json:"slotId,omitempty"`
}

// BatchRequest is a submitted batch of operations. A batch is applied
// atomically: any validation error rejects the whole batch and the previous
// version is retained.
type BatchRequest struct {
	BatchID string `json:"batchId,omitempty"`
	Note    string `json:"note,omitempty"`
	Ops     []Op   `json:"ops"`
}

// UnmarshalJSON accepts the canonical envelope and several relaxed shapes
// ({"op":...}, inline order fields, a single inline confirm).
func (o *Op) UnmarshalJSON(b []byte) error {
	var head struct {
		Type string `json:"type"`
		Op   string `json:"op"`
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(b, &head); err != nil {
		return err
	}
	o.Type = firstNonEmpty(head.Type, head.Op, head.Kind)

	var p struct {
		Order      *OrderInput    `json:"order"`
		Slot       *SlotInput     `json:"slot"`
		OrderID    string         `json:"orderId"`
		ID         string         `json:"id"`
		Units      int            `json:"units"`
		Priority   Priority       `json:"priority"`
		Compatible []string       `json:"compatible"`
		Cost       map[string]int `json:"cost"`
		Costs      map[string]int `json:"costs"`
		Capacity   int            `json:"capacity"`
		SlotID     string         `json:"slotId"`
		Items      []ConfirmItem  `json:"items"`
	}
	if err := json.Unmarshal(b, &p); err != nil {
		return err
	}
	o.Order = p.Order
	o.Slot = p.Slot
	o.OrderID = p.OrderID
	o.ID = p.ID
	o.Units = p.Units
	o.Priority = p.Priority
	o.Compatible = p.Compatible
	o.Cost = p.Cost
	o.Costs = p.Costs
	o.Capacity = p.Capacity
	o.SlotID = p.SlotID
	o.Items = p.Items
	return nil
}

// Normalize fills canonical payload fields from relaxed inline forms and
// returns the canonical operation type. It is called after decoding and
// before validation.
func (o *Op) Normalize() error {
	switch normalizeOpType(o.Type) {
	case opUpsertOrder:
		o.Type = opUpsertOrder
		if o.Order == nil {
			id := firstNonEmpty(o.OrderID, o.ID)
			cost := mergeCostMaps(o.Cost, o.Costs)
			o.Order = &OrderInput{
				ID:         id,
				Priority:   o.Priority,
				Units:      o.Units,
				Compatible: o.Compatible,
				Cost:       cost,
			}
		} else {
			if o.Order.Cost == nil {
				o.Order.Cost = mergeCostMaps(o.Order.Cost, o.Order.Costs)
			}
		}
	case opCancelOrder:
		o.Type = opCancelOrder
		if o.OrderID == "" {
			o.OrderID = o.ID
		}
	case opConfirm:
		o.Type = opConfirm
		if len(o.Items) == 0 && (o.OrderID != "" || o.ID != "") {
			oid := firstNonEmpty(o.OrderID, o.ID)
			items := o.Items
			if o.SlotID != "" || o.Units != 0 {
				items = append(items, ConfirmItem{OrderID: oid, SlotID: o.SlotID, Units: o.Units})
			} else {
				// No explicit lines: confirm every currently temporary line
				// of the order (filled in by the engine at apply time).
				o.OrderID = oid
			}
			o.Items = items
		}
	case opUpsertSlot:
		o.Type = opUpsertSlot
		if o.Slot == nil {
			o.Slot = &SlotInput{ID: firstNonEmpty(o.ID, o.SlotID), Capacity: o.Capacity}
		}
	default:
		return fmt.Errorf("pilot: unknown operation type %q", o.Type)
	}
	return nil
}

const (
	opUpsertOrder = "upsert_order"
	opCancelOrder = "cancel_order"
	opConfirm     = "confirm"
	opUpsertSlot  = "upsert_slot"
)

func normalizeOpType(t string) string {
	switch strings.ToLower(strings.TrimSpace(t)) {
	case "upsert_order", "upsert-order", "order", "upsert", "put_order", "update_order":
		return opUpsertOrder
	case "cancel_order", "cancel-order", "cancel", "delete_order", "remove_order":
		return opCancelOrder
	case "confirm", "confirm_all", "loading_confirm", "load_confirm":
		return opConfirm
	case "upsert_slot", "upsert-slot", "slot", "put_slot", "update_slot", "set_capacity":
		return opUpsertSlot
	default:
		return t
	}
}

func mergeCostMaps(a, b map[string]int) map[string]int {
	if len(a) == 0 && len(b) == 0 {
		return nil
	}
	out := make(map[string]int, len(a)+len(b))
	for k, v := range b {
		out[k] = v
	}
	for k, v := range a {
		out[k] = v
	}
	return out
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if v != "" {
			return v
		}
	}
	return ""
}

// AllocationItem is one portion of an edge allocation: either confirmed
// (loading-checked, immutable) or temporary (the current optimizer plan).
type AllocationItem struct {
	OrderID string `json:"orderId"`
	SlotID  string `json:"slotId"`
	Units   int    `json:"units"`
	State   string `json:"state"` // "confirmed" | "temporary"
	// BatchID is the submission batch that last created or changed this
	// portion. It is the handle for "which batch changed the allocation".
	BatchID string `json:"batchId"`
}

// AllocationLine is the edge-aggregated view combining both portions.
type AllocationLine struct {
	OrderID          string `json:"orderId"`
	SlotID           string `json:"slotId"`
	ConfirmedUnits   int    `json:"confirmedUnits"`
	TemporaryUnits   int    `json:"temporaryUnits"`
	Units            int    `json:"units"`
	State            string `json:"state"` // confirmed | temporary | mixed
	ConfirmedBatchID string `json:"confirmedBatchId,omitempty"`
	TemporaryBatchID string `json:"temporaryBatchId,omitempty"`
	BatchID          string `json:"batchId"` // most recent batch touching the edge
}

// OrderStatus is the per-order query view including the unmet remainder.
type OrderStatus struct {
	ID             string   `json:"id"`
	Seq            int      `json:"seq"`
	Priority       string   `json:"priority"`
	Units          int      `json:"units"`
	Active         bool     `json:"active"`
	Compatible     []string `json:"compatible"`
	ConfirmedUnits int      `json:"confirmedUnits"`
	TemporaryUnits int      `json:"temporaryUnits"`
	FulfilledUnits int      `json:"fulfilledUnits"`
	UnmetUnits     int      `json:"unmetUnits"`
	Status         string   `json:"status"` // fulfilled | partial | unmet | cancelled
}

// SlotStatus is the per-slot capacity usage view.
type SlotStatus struct {
	ID            string `json:"id"`
	Capacity      int    `json:"capacity"`
	ConfirmedUsed int    `json:"confirmedUsed"`
	TemporaryUsed int    `json:"temporaryUsed"`
	Used          int    `json:"used"`
	Free          int    `json:"free"`
}

// Scores are the three optimized objective layers (plus demand totals).
type Scores struct {
	HighFulfilled   int   `json:"highFulfilled"`
	NormalFulfilled int   `json:"normalFulfilled"`
	HighDemand      int   `json:"highDemand"`
	NormalDemand    int   `json:"normalDemand"`
	TotalCost       int64 `json:"totalCost"`
	TemporaryCost   int64 `json:"temporaryCost"`
}

// ChangeEntry describes one edge/portion difference produced by a batch.
type ChangeEntry struct {
	Kind    string `json:"kind"` // added | removed | increased | decreased | confirmed
	OrderID string `json:"orderId"`
	SlotID  string `json:"slotId"`
	State   string `json:"state"` // confirmed | temporary
	From    int    `json:"fromUnits"`
	To      int    `json:"toUnits"`
	Delta   int    `json:"delta"`
}

// GroupInfo describes one mutually incompatible transaction group (a
// connected component of the order/slot compatibility graph).
type GroupInfo struct {
	GroupID string   `json:"groupId"`
	Key     string   `json:"key"`
	Orders  []string `json:"orders"`
	Slots   []string `json:"slots"`
}

// GroupTraversal reports what one batch did to one group.
type GroupTraversal struct {
	GroupID      string   `json:"groupId"`
	Key          string   `json:"key"`
	Orders       []string `json:"orders"`
	Slots        []string `json:"slots"`
	Traversed    bool     `json:"traversed"`
	Reallocated  bool     `json:"reallocated"`
	ChangedLines int      `json:"changedLines"`
}

// BatchRecord is the durable (in-memory) record of one committed
// submission and its effect on allocations and groups.
type BatchRecord struct {
	Seq               int              `json:"seq"`
	BatchID           string           `json:"batchId"`
	Kind              string           `json:"kind"` // load | update
	Note              string           `json:"note,omitempty"`
	Ops               []Op             `json:"ops"`
	Version           int64            `json:"version"`
	Changes           []ChangeEntry    `json:"changes"`
	GroupsTotal       int              `json:"groupsTotal"`
	GroupsTraversed   int              `json:"groupsTraversed"`
	GroupsReallocated int              `json:"groupsReallocated"`
	Groups            []GroupTraversal `json:"groups"`
	Scores            Scores           `json:"scores"`
}

// State is the full query snapshot returned by GET /v1/state.
type State struct {
	Version     int64            `json:"version"`
	BatchSeq    int              `json:"batchSeq"`
	LastBatchID string           `json:"lastBatchId"`
	Slots       []SlotStatus     `json:"slots"`
	Orders      []OrderStatus    `json:"orders"`
	Allocations []AllocationItem `json:"allocations"`
	Lines       []AllocationLine `json:"lines"`
	Scores      Scores           `json:"scores"`
	Groups      []GroupInfo      `json:"groups"`
	LastBatch   *BatchRecord     `json:"lastBatch,omitempty"`
}

// BatchResponse is returned by mutation endpoints.
type BatchResponse struct {
	Batch BatchRecord `json:"batch"`
	State State       `json:"state"`
}

// ValidationError lists every reason a batch was rejected. The engine state
// is untouched when this is returned.
type ValidationError struct {
	Reasons []string `json:"reasons"`
}

// Error implements error.
func (e *ValidationError) Error() string {
	return "pilot: batch validation failed: " + strings.Join(e.Reasons, "; ")
}

// ConflictError means a batch ID was reused.
type ConflictError struct{ BatchID string }

func (e *ConflictError) Error() string {
	return fmt.Sprintf("pilot: duplicate batchId %q", e.BatchID)
}
