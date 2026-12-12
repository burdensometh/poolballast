package reservation

import (
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"

	"poolballast/internal/wire"
)

func groupFixture() GroupRequest {
	return GroupRequest{
		ID: "batch-01", TTLSeconds: 300,
		Items: []GroupItemRequest{
			{Object: "obj-a", Pool: "north", Size: 8192},
			{Object: "obj-b", Pool: "south", Size: 4096, ExpectedGeneration: 2},
		},
	}
}

func TestValidateGroupAcceptsFixture(t *testing.T) {
	if err := validateGroup(groupFixture()); err != nil {
		t.Fatalf("fixture should validate: %v", err)
	}
}

func TestValidateGroupRejects(t *testing.T) {
	cases := map[string]func(*GroupRequest){
		"bad id":   func(r *GroupRequest) { r.ID = "not/a/name" },
		"ttl low":  func(r *GroupRequest) { r.TTLSeconds = 0 },
		"ttl high": func(r *GroupRequest) { r.TTLSeconds = 86401 },
		"no items": func(r *GroupRequest) { r.Items = nil },
		"too many items": func(r *GroupRequest) {
			r.Items = make([]GroupItemRequest, maxGroupItems+1)
			for i := range r.Items {
				r.Items[i] = GroupItemRequest{Object: strings.Repeat("o", 2) + string(rune('a'+i%26)) + string(rune('0'+i/26)), Pool: "north", Size: 1}
			}
		},
		"bad object":          func(r *GroupRequest) { r.Items[0].Object = "" },
		"bad pool":            func(r *GroupRequest) { r.Items[0].Pool = "no/pool" },
		"zero size":           func(r *GroupRequest) { r.Items[0].Size = 0 },
		"oversize":            func(r *GroupRequest) { r.Items[0].Size = 1 << 31 },
		"negative generation": func(r *GroupRequest) { r.Items[0].ExpectedGeneration = -1 },
		"duplicate object": func(r *GroupRequest) {
			r.Items[1].Object = r.Items[0].Object
		},
		"derived id too long": func(r *GroupRequest) {
			r.ID = strings.Repeat("g", 96)
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			req := groupFixture()
			mutate(&req)
			if err := validateGroup(req); err == nil {
				t.Fatalf("expected rejection")
			}
		})
	}
}

func TestGroupSpecRoundTrip(t *testing.T) {
	req := groupFixture()
	encoded, err := json.Marshal(req.spec())
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := decodeSpec(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(decoded, req.spec()) {
		t.Fatalf("spec changed across encoding: %+v != %+v", decoded, req.spec())
	}
}

func TestGroupSpecDetectsReplayDrift(t *testing.T) {
	req := groupFixture()
	encoded, _ := json.Marshal(req.spec())
	decoded, err := decodeSpec(encoded)
	if err != nil {
		t.Fatal(err)
	}
	mutations := map[string]func(*GroupRequest){
		"ttl":      func(r *GroupRequest) { r.TTLSeconds++ },
		"size":     func(r *GroupRequest) { r.Items[0].Size++ },
		"pool":     func(r *GroupRequest) { r.Items[0].Pool = "south" },
		"object":   func(r *GroupRequest) { r.Items[0].Object = "other" },
		"order":    func(r *GroupRequest) { r.Items[0], r.Items[1] = r.Items[1], r.Items[0] },
		"item set": func(r *GroupRequest) { r.Items = r.Items[:1] },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			replay := groupFixture()
			mutate(&replay)
			if reflect.DeepEqual(decoded, replay.spec()) {
				t.Fatalf("mutated replay must not match the stored spec")
			}
		})
	}
}

func TestSpecPoolsSortedUnique(t *testing.T) {
	req := GroupRequest{Items: []GroupItemRequest{
		{Object: "a", Pool: "south", Size: 1},
		{Object: "b", Pool: "north", Size: 1},
		{Object: "c", Pool: "south", Size: 1},
	}}
	pools := specPools(req.spec())
	if len(pools) != 2 || pools[0] != "north" || pools[1] != "south" {
		t.Fatalf("pools not sorted and deduplicated: %v", pools)
	}
}

func TestDecisiveClassification(t *testing.T) {
	if !decisive(wire.Full("no contiguous extent large enough")) {
		t.Fatalf("no_space must be decisive")
	}
	if !decisive(wire.Conflict("token already released")) {
		t.Fatalf("conflict must be decisive")
	}
	if decisive(wire.Unavailable("storage node not responding")) {
		t.Fatalf("unavailable must stay retryable")
	}
	if decisive(errors.New("connection reset")) {
		t.Fatalf("plain errors must stay retryable")
	}
}
