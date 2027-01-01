package main

import (
	"github.com/stretchr/testify/require"

	"github.com/OpenLinker-ai/openlinker-core/pkg/collaboration"
	"github.com/OpenLinker-ai/openlinker-core/pkg/config"
)

func (f *adminFixture) update(mode string, features doc) doc {
	f.mode()
	return doc{"mode": mode, "features": features, "mode_epoch": f.modeEpoch, "incarnation": f.incarnation}
}

func testFeatureUpdates(f *adminFixture) {
	t := f.t
	u := f.user()
	i := f.item(u, "open")
	offer := f.offer(i, nil)
	startEpoch := f.modeEpoch
	open := f.operation(u, "work", "open")
	both := doc{"sources": true, "p1_sources": true}
	f.invoke("mode", f.update("on", both), false)
	f.sharing = "drain"
	f.invoke("mode", f.update("on", both), false)
	f.sharing = "on"
	for _, bad := range []doc{
		{}, {"sources": "true"}, {"p1_sources": true}, {"notices": nil}, {"views": false},
		{"extensions": doc{}}, {"extensions": doc{"flows": "on"}}, {"extensions": doc{"consensus": "yes"}},
		{"extensions": doc{"unknown": "disabled"}}, {"extensions": []string{"plans"}},
		{"sources": false, "p1_sources": true, "notices": true},
	} {
		f.invoke("mode", f.update("on", bad), false)
	}
	f.invoke("mode", f.update("drain", both), false)
	f.invoke("mode", f.update("blocked", doc{"notices": true}), false)
	invalid := f.update("on", both)
	delete(invalid, "mode_epoch")
	f.invoke("mode", invalid, false)
	invalid = f.update("on", both)
	invalid["incarnation"] = f.incarnation + 1
	f.invoke("mode", invalid, false)
	f.mode()
	require.Equal(t, startEpoch, f.modeEpoch)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='open'", open))
	require.Zero(t, f.count("SELECT count(*) FROM work_mode WHERE notices_enabled OR sources_enabled OR p1_sources_enabled"))
	full := f.update("on", doc{"sources": true, "p1_sources": true, "notices": true, "extensions": doc{
		"files": "on", "sessions": "on", "flows": "on", "interactions": "on", "consensus": "on", "plans": "on", "rosters": "on", "parts": "on",
	}})
	first := f.invoke("mode", full, true)
	require.EqualValues(t, startEpoch+1, first["mode_epoch"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_operations WHERE op_ref=$1 AND state='closed_unused'", open))
	f.invoke("mode", full, false)
	f.invoke("mode", f.update("on", doc{"notices": false, "extensions": doc{"files": "finishing", "parts": "disabled"}}), true)
	after := f.invoke("inventory", nil, true)["features"].(doc)
	require.Equal(t, false, after["notices"])
	require.Equal(t, true, after["sources"])
	require.Equal(t, true, after["p1_sources"])
	require.Equal(t, "on", after["extensions"].(doc)["flows"])
	require.Equal(t, "finishing", after["extensions"].(doc)["files"])
	require.Equal(t, "disabled", after["extensions"].(doc)["parts"])
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_offers o JOIN work_mode m USING(invite_epoch) WHERE o.id=$1 AND o.closed_at IS NULL", offer))
	f.invoke("mode", f.update("on", doc{"notices": false}), true)
	f.mode()
	require.Equal(t, startEpoch+2, f.modeEpoch)
	f.invoke("mode", f.update("on", doc{"notices": true}), true)
	f.invoke("mode", doc{"mode": "drain"}, true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_mode WHERE NOT sources_enabled AND NOT p1_sources_enabled AND notices_enabled"))
	staleConfig := &config.Config{WorkItemsMode: "on", WorkBindingSecret: f.secret, WorkSourcesEnabled: true, WorkP1SourcesEnabled: true,
		AgentSharingMode: "on", WorkNoticesEnabled: true, WorkExtensions: "files:on"}
	require.NoError(t, collaboration.NewHandler(f.db, staleConfig, nil).Prepare(f.ctx))
	f.status("drain", true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_mode WHERE NOT sources_enabled AND NOT p1_sources_enabled AND extensions->>'files'='finishing'"))
	f.invoke("mode", doc{"mode": "on"}, true)
	require.Zero(t, f.count("SELECT count(*) FROM work_mode WHERE sources_enabled OR p1_sources_enabled"))
	f.invoke("mode", f.update("on", doc{"sources": true}), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_mode WHERE sources_enabled AND NOT p1_sources_enabled"))
	f.invoke("mode", f.update("on", doc{"p1_sources": true}), true)
	require.Equal(t, 1, f.count("SELECT count(*) FROM work_mode WHERE sources_enabled AND p1_sources_enabled"))
	f.invoke("mode", f.update("on", doc{"sources": false, "p1_sources": false}), true)
	require.Zero(t, f.count("SELECT count(*) FROM work_mode WHERE sources_enabled OR p1_sources_enabled"))
	f.invoke("mode", doc{"mode": "blocked"}, true)
	require.NoError(t, collaboration.NewHandler(f.db, staleConfig, nil).Prepare(f.ctx))
	f.status("blocked", true)
}

func testFeatureRace(f *adminFixture) {
	t := f.t
	var wins [2]int
	for n := 0; n < 102; n++ {
		f.mode()
		initialEpoch := f.modeEpoch
		features := []doc{{"sources": true}, {"notices": true}}
		args := [2][]byte{}
		for k, patch := range features {
			args[k] = encoded(t, f.update("on", patch))
		}
		winner := f.compete(n, "mode", args, "old_generation")
		if n >= 2 {
			wins[winner]++
		}
		f.mode()
		require.Equal(t, initialEpoch+1, f.modeEpoch)
		require.Equal(t, 1, f.count("SELECT count(*) FROM work_mode WHERE sources_enabled<>notices_enabled"))
		f.invoke("mode", f.update("on", doc{"sources": false, "notices": false}), true)
	}
	t.Logf("2 ordered pairs and 100 concurrent pairs of updates. Winners in unordered pairs: sources=%d notices=%d", wins[0], wins[1])
}

func testIndependentInteractions(f *adminFixture) {
	t := f.t
	f.invoke("mode", doc{"mode": "drain"}, true)
	f.invoke("mode", doc{"mode": "off"}, true)
	for _, state := range []string{"on", "finishing", "disabled"} {
		f.invoke("mode", f.update("off", doc{"extensions": doc{"interactions": state}}), true)
		cfg := &config.Config{WorkItemsMode: "on", WorkBindingSecret: f.secret, WorkExtensions: "interactions:on"}
		require.NoError(t, collaboration.NewHandler(f.db, cfg, nil).Prepare(f.ctx))
		report := f.invoke("inventory", nil, true)
		require.Equal(t, "off", report["mode"])
		require.Equal(t, state, report["features"].(doc)["extensions"].(doc)["interactions"])
		require.Zero(t, f.count("SELECT count(*) FROM work_mode WHERE sources_enabled OR p1_sources_enabled OR notices_enabled"))
	}
}
