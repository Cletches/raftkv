package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// Member is one server in the cluster's configuration (DESIGN.md,
// Membership changes).
type Member struct {
	ID string
	// Addr is where the member serves RPCs. Raft itself never dials it; it
	// travels with the configuration so a node added later can learn where
	// every other node is. May be empty when the transport finds peers by
	// other means.
	Addr string
	// Voter reports whether the member votes and counts toward majorities.
	// A non-voter receives the log but does not count. New servers join as
	// non-voters until they have caught up.
	Voter bool
}

// Membership is a cluster configuration: every member, sorted by ID.
type Membership []Member

// Get returns the member with the given ID.
func (m Membership) Get(id string) (Member, bool) {
	i, ok := slices.BinarySearchFunc(m, id, func(x Member, id string) int { return strings.Compare(x.ID, id) })
	if !ok {
		return Member{}, false
	}
	return m[i], true
}

// IsVoter reports whether id is a voting member.
func (m Membership) IsVoter(id string) bool {
	x, ok := m.Get(id)
	return ok && x.Voter
}

// Voters returns the IDs of the voting members.
func (m Membership) Voters() []string {
	var out []string
	for _, x := range m {
		if x.Voter {
			out = append(out, x.ID)
		}
	}
	return out
}

// with returns a copy of m with x added, or replacing the member that has
// x's ID.
func (m Membership) with(x Member) Membership {
	out := slices.DeleteFunc(slices.Clone(m), func(y Member) bool { return y.ID == x.ID })
	out = append(out, x)
	slices.SortFunc(out, func(a, b Member) int { return strings.Compare(a.ID, b.ID) })
	return out
}

// without returns a copy of m without the member id.
func (m Membership) without(id string) Membership {
	return slices.DeleteFunc(slices.Clone(m), func(y Member) bool { return y.ID == id })
}

func (m Membership) String() string {
	parts := make([]string, len(m))
	for i, x := range m {
		parts[i] = x.ID
		if !x.Voter {
			parts[i] += "(non-voter)"
		}
	}
	return "[" + strings.Join(parts, " ") + "]"
}

// validate checks that IDs are non-empty, unique and sorted.
func (m Membership) validate() error {
	for i, x := range m {
		if x.ID == "" {
			return errors.New("raft: membership has an empty ID")
		}
		if i > 0 && m[i-1].ID >= x.ID {
			return fmt.Errorf("raft: membership IDs are repeated or out of order at %q", x.ID)
		}
	}
	return nil
}

// Membership encoding, used in configuration log entries, snapshots and on
// the wire:
//
//	version uvarint  1
//	count   uvarint
//	count times:
//	  voter  byte    1 or 0
//	  id     uvarint length, then the bytes
//	  addr   uvarint length, then the bytes
const membershipVersion = 1

// EncodeMembership returns m's binary encoding.
func EncodeMembership(m Membership) []byte {
	b := binary.AppendUvarint(nil, membershipVersion)
	b = binary.AppendUvarint(b, uint64(len(m)))
	for _, x := range m {
		voter := byte(0)
		if x.Voter {
			voter = 1
		}
		b = append(b, voter)
		b = binary.AppendUvarint(b, uint64(len(x.ID)))
		b = append(b, x.ID...)
		b = binary.AppendUvarint(b, uint64(len(x.Addr)))
		b = append(b, x.Addr...)
	}
	return b
}

// DecodeMembership parses EncodeMembership's output. It rejects anything
// malformed, including repeated or unsorted IDs.
func DecodeMembership(b []byte) (Membership, error) {
	bad := func(what string) (Membership, error) {
		return nil, fmt.Errorf("raft: bad membership encoding: %s", what)
	}
	uvarint := func() (uint64, bool) {
		v, n := binary.Uvarint(b)
		if n <= 0 {
			return 0, false
		}
		b = b[n:]
		return v, true
	}
	str := func() (string, bool) {
		n, ok := uvarint()
		if !ok || n > uint64(len(b)) {
			return "", false
		}
		s := string(b[:n])
		b = b[n:]
		return s, true
	}
	if v, ok := uvarint(); !ok || v != membershipVersion {
		return bad("unknown version")
	}
	count, ok := uvarint()
	// Each member takes at least 3 bytes, which bounds count before any
	// allocation.
	if !ok || count > uint64(len(b))/3 {
		return bad("bad member count")
	}
	m := make(Membership, 0, count)
	for range count {
		if len(b) == 0 || b[0] > 1 {
			return bad("bad voter flag")
		}
		x := Member{Voter: b[0] == 1}
		b = b[1:]
		if x.ID, ok = str(); !ok {
			return bad("truncated ID")
		}
		if x.Addr, ok = str(); !ok {
			return bad("truncated address")
		}
		m = append(m, x)
	}
	if len(b) != 0 {
		return bad("trailing bytes")
	}
	if err := m.validate(); err != nil {
		return nil, err
	}
	return m, nil
}
