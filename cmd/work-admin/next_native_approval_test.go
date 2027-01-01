package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

type nativeApproval struct {
	*nextRecoveryFixture
	agent, owner, proof string
}

func (f *nextRecoveryFixture) nativeApproval() nativeApproval {
	f.t.Helper()
	a := nativeApproval{f, uuid.NewString(), f.user(), "native_binding.v1." + strings.Repeat("d", 64)}
	f.exec(`INSERT INTO agents(id,creator_id,slug,name,description,endpoint_url,connection_mode,price_per_call_cents)
 VALUES($1,$2,$3,'Native','Synthetic','openlinker-runtime://native','runtime',0)`, a.agent, a.owner, "native-"+a.agent)
	return a
}

func (a nativeApproval) ticket(gen int, enable bool) doc {
	return a.statement("next-native", uuid.NewString(), doc{"agent_id": a.agent, "operator_id": a.owner, "native_binding": a.proof, "generation": gen, "enabled": enable})
}

func (a nativeApproval) verify(n int, enabled bool) {
	a.t.Helper()
	require.Equal(a.t, 1, a.count(`SELECT count(*) FROM runtime_native_bindings WHERE agent_id=$1 AND operator_id=$2 AND native_binding=$3 AND generation=$4 AND enabled=$5`, a.agent, a.owner, a.proof, n, enabled))
	require.Equal(a.t, n, a.count("SELECT count(*) FROM work_next_admin_changes WHERE action='next-native'"))
}

func TestNextNativeApprovalPostgres(t *testing.T) {
	nextRecoverySuite(t, map[string]func(*nextRecoveryFixture){
		"enroll": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			claim := a.ticket(0, true)
			response := a.approve(claim, true)
			a.verify(1, true)
			require.EqualValues(f.t, 1, response["generation"])
			require.Equal(f.t, true, response["enabled"])
			file := filepath.Join(f.root, "next-change-"+claim["case_ref"].(string)+".json")
			raw, err := os.ReadFile(file)
			require.NoError(f.t, err)
			for _, secret := range []string{a.agent, a.owner, a.proof, f.deployment, f.secret} {
				require.NotContains(f.t, string(raw), secret)
				require.NotContains(f.t, string(encoded(f.t, response)), secret)
			}
			a.approve(claim, false)
			a.approve(a.ticket(1, true), false)
			a.verify(1, true)
			a.invoke("inventory", nil, true)
		},
		"rotate": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			second := a
			second.proof = "native_binding.v1." + strings.Repeat("a", 64)
			a.approve(a.ticket(0, false), false)
			a.approve(a.ticket(0, true), true)
			second.approve(second.ticket(1, true), false)
			second.approve(second.ticket(1, false), false)
			a.verify(1, true)
			a.approve(a.ticket(1, false), true)
			a.verify(2, false)
			second.approve(second.ticket(2, true), true)
			second.verify(3, true)
			a.approve(a.ticket(1, false), false)
			second.approve(second.ticket(3, false), true)
			a.approve(a.ticket(4, true), true)
			a.verify(5, true)
		},
		"malformed": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			for _, proof := range []any{"", a.proof + " ", "native_binding.v1." + strings.Repeat("0", 64), strings.ToUpper(a.proof), a.proof[18:], nil, 17} {
				claim := a.ticket(0, true)
				claim["scope"].(doc)["native_binding"] = proof
				a.approve(claim, false)
			}
			for key, value := range (doc{"operator_id": f.user(), "agent_id": uuid.NewString(), "enabled": "true", "extra": "surplus", "generation": -1}) {
				claim := a.ticket(0, true)
				claim["scope"].(doc)[key] = value
				a.approve(claim, false)
			}
			a.invoke("next-native", a.signed(a.ticket(0, true), "recovery", "reviewer"), false)
			a.invoke("next-native", a.signed(a.ticket(0, true), "governance", "recovery"), false)
			require.Zero(f.t, a.count("SELECT count(*) FROM runtime_native_bindings"))
			a.approve(a.ticket(0, true), true)
		},
		"authority": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			a.exec("UPDATE public.agents SET lifecycle_status='disabled' WHERE id=$1", a.agent)
			a.approve(a.ticket(0, true), false)
			a.exec("UPDATE public.agents SET lifecycle_status='active',connection_mode='direct_http',endpoint_url='https://test.invalid' WHERE id=$1", a.agent)
			a.approve(a.ticket(0, true), false)
			a.exec("UPDATE public.agents SET connection_mode='runtime',endpoint_url='openlinker-runtime://native' WHERE id=$1", a.agent)
			a.approve(a.ticket(0, true), true)
			a.exec("UPDATE public.users SET disabled_at=clock_timestamp() WHERE id=$1", a.owner)
			a.approve(a.ticket(1, false), true)
			a.approve(a.ticket(2, true), false)
			a.verify(2, false)
		},
		"recovery": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			a.approve(a.ticket(0, true), true)
			revoke := a.ticket(1, false)
			a.invoke("restore-isolate", nil, true)
			a.approve(revoke, false)
			a.verify(1, true)
		},
		"race": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			votes := [2][]byte{}
			for i := range votes {
				votes[i] = encoded(f.t, a.signed(a.ticket(0, true), "governance", "reviewer"))
			}
			a.compete(2, "next-native", votes, "old_generation")
			a.verify(1, true)
		},
		"missing_evidence": func(f *nextRecoveryFixture) {
			a := f.nativeApproval()
			claim := a.ticket(0, true)
			a.approve(claim, true)
			file := filepath.Join(f.root, "next-change-"+claim["case_ref"].(string)+".json")
			original, err := os.ReadFile(file)
			require.NoError(f.t, err)
			require.NoError(f.t, os.Remove(file))
			a.invoke("inventory", nil, false)
			a.approve(a.ticket(1, false), false)
			a.verify(1, true)
			require.NoError(f.t, os.WriteFile(file, original, 0600))
			a.approve(a.ticket(1, false), true)
			a.verify(2, false)
		},
	})
}
