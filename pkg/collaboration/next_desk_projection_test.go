package collaboration

import (
	"cmp"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func deskProjectionCommand() *command {
	return &command{actor: "10000000-0000-4000-8000-000000000001", epoch: 2, deployment: "20000000-0000-4000-8000-000000000001",
		cfg: &config.Config{WorkBindingSecret: "isolated-desk-projection"}, now: time.Date(2026, 12, 30, 5, 6, 7, 8, time.UTC)}
}

func deskProjectionActions(c *command, n int) []deskAction {
	result := make([]deskAction, n)
	for i := range result {
		id := fmt.Sprintf("30000000-0000-4000-8000-%012d", i)
		result[i] = deskAction{Key: id, Occurrence: id, Version: strconv.Itoa(i + 1), Kind: "review", Role: "R", Lane: "mine",
			Object: id, Route: "item", Since: c.now.Add(-time.Hour), legacy: id, ItemID: id, Allowed: []string{"review.decide"},
			Condition: "V1", preference: int64(i), policy: 1}
	}
	return result
}

func TestNextDeskProjectionEquivalent(t *testing.T) {
	t.Parallel()
	for _, domain := range []string{"desk", "handover", "closeout"} {
		for profile := 0; profile < 4; profile++ {
			c := deskProjectionCommand()
			switch profile {
			case 1:
				c.actor = "\u4e59\u2028<&>\\\""
			case 2:
				c.epoch = 101
			case 3:
				c.cfg.WorkBindingSecret = "different"
				c.deployment = "restored"
			}
			in := deskProjectionActions(c, 200)
			for i := range in {
				a := &in[i]
				if i%2 == 1 {
					a.legacy = ""
					a.ItemID = ""
					a.Role = "author"
					a.Route = "checks"
				}
				if i%3 == 0 {
					a.Due = c.now.Add(7 * time.Minute).In(time.FixedZone("z", 19800))
					a.Hard = c.now.Add(29 * time.Hour)
				}
				if i%4 == 0 {
					a.Allowed = nil
				}
				if i%5 == 0 {
					a.Version = "\u4ea4\u4ed8\u2029\n\t\x00\xff"
					a.Condition = "a<b>&"
					a.Allowed = []string{"read", "\u95ee\"\\"}
				}
				if i%7 == 0 {
					a.Role = "\u4eba\x00"
					a.Object += " /\n"
				}
			}
			prior := slices.Clone(in)
			rows, err := deskMaterialize(c, "work", domain, in)
			require.NoError(t, err)
			require.Equal(t, prior, in)
			require.Len(t, rows, len(in))
			opaque := func(purpose string, parts ...any) string {
				b, err := base64.RawURLEncoding.DecodeString(c.digest("desk."+purpose, []any{c.actor, c.epoch, parts}))
				require.NoError(t, err)
				id := uuid.UUID(b[:16])
				id[6] = id[6]&15 | 64
				id[8] = id[8]&63 | 128
				return id.String()
			}
			for _, parts := range [][]any{{"site", 0}, {"site", 9}, {"scope", true, 12, -12, nil}, {"<>&\u2028\n", "\xff"}, nil} {
				require.Equal(t, opaque("page.slot", parts...), deskOpaque(c, "page.slot", parts...))
			}
			for i, r := range rows {
				a := in[i]
				ref := a.Occurrence
				if a.legacy == "" {
					ref = opaque("action", "work", a.Key, a.Kind, a.Role, a.Occurrence)
				}
				require.Equal(t, ref, r.ref)
				if a.ItemID != "" {
					require.Equal(t, opaque("group", "item", a.ItemID), r.group)
				} else {
					require.Equal(t, opaque("group", "work", a.Route, a.Object), r.group)
				}
				if domain != "desk" {
					require.Equal(t, opaque("responsibility", domain, "work", ref), r.responsibility)
				} else {
					require.Empty(t, r.responsibility)
				}
				allowed := a.Allowed
				if allowed == nil {
					allowed = []string{}
				}
				require.Equal(t, allowed, r.Allowed)
				b, err := base64.RawURLEncoding.DecodeString(c.digest("desk.revision", []any{c.actor, c.epoch, ref, a.Version, a.Due, a.Hard, a.preference, r.policy, a.Role, a.Kind, allowed, a.Condition, ""}))
				require.NoError(t, err)
				require.Equal(t, "D"+strconv.FormatUint((binary.BigEndian.Uint64(b[:8])>>12)+1, 10), r.revision)
			}
		}
	}
}

func TestNextDeskProjectionRejectsInvalidTime(t *testing.T) {
	c := deskProjectionCommand()
	for _, field := range []string{"hard", "due"} {
		in := deskProjectionActions(c, 2)
		bad := time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
		if field == "hard" {
			in[1].Hard = bad
		} else {
			in[1].Due = bad
		}
		rows, err := deskMaterialize(c, "work", "desk", in)
		require.Error(t, err)
		require.Nil(t, rows)
	}
}

func TestNextDeskFreezeOrdering(t *testing.T) {
	t.Parallel()
	c := deskProjectionCommand()
	p := deskPage{AsOf: c.now}
	p.freeze(nil)
	require.NotNil(t, p.Members)
	in := deskProjectionActions(c, 200)
	for i := range in {
		a := &in[i]
		switch i % 5 {
		case 0:
			a.Hard = c.now.Add(24 * time.Hour)
		case 1:
			a.Due = c.now
		case 2:
			a.Due = c.now.Add(2 * time.Hour)
		case 3:
			a.Hard = c.now.Add(3 * 24 * time.Hour)
			a.Due = a.Hard.Add(3 * time.Hour)
		}
		a.Since = c.now.Add(-time.Minute * time.Duration(i%11))
	}
	all, err := deskMaterialize(c, "work", "desk", in)
	require.NoError(t, err)
	byRef := deskRows{}
	for _, r := range all {
		byRef[r.ref] = &r
	}
	slices.SortFunc(all, func(a, b deskRow) int {
		ap, ad := a.priority(c.now)
		bp, bd := b.priority(c.now)
		return cmp.Or(cmp.Compare(ap, bp), ad.Compare(bd), a.Since.Compare(b.Since), cmp.Compare(a.ref, b.ref))
	})
	for range 3 {
		p.freeze(byRef)
		require.Len(t, p.Members, len(all))
		for i, r := range all {
			require.Equal(t, r.member(), p.Members[i])
		}
	}
}

func BenchmarkNextDeskProjection(b *testing.B) {
	c := deskProjectionCommand()
	in := deskProjectionActions(c, 200)
	b.ReportAllocs()
	for b.Loop() {
		rows, err := deskMaterialize(c, "work", "desk", in)
		if err != nil || len(rows) != len(in) {
			b.Fatal("projection")
		}
		live := make(deskRows, len(rows))
		for i := range rows {
			live[rows[i].ref] = &rows[i]
		}
		p := deskPage{AsOf: c.now}
		p.freeze(live)
		if len(p.Members) != len(in) {
			b.Fatal("incomplete")
		}
	}
}
