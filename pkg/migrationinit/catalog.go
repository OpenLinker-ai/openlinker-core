package migrationinit

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

func CurrentCoreShape() SchemaShape {
	shape, _ := expectedCoreShape(CoreVersion)
	return shape
}

func expectedCoreShape(version int64) (SchemaShape, bool) {
	expected, ok := coreCatalogs[version]
	if !ok {
		return SchemaShape{}, false
	}
	expected.CoreIdentities = 1
	expected.RuntimeControls = 1
	expected.CurrentRuntime = 1
	expected.RuntimeWires = 5
	expected.CurrentWire = 1
	expected.PreviousWire = 1
	expected.BuiltInSkills = 30
	expected.BuiltInSkillCases = 15
	if version >= 111 {
		expected.WorkModes = 1
	}
	if version >= 116 {
		expected.WorkFileLimits = 1
		expected.ExternalFileColumns = 1
	}
	if version >= 118 {
		expected.WorkInboxStates = 1
	}
	return expected, true
}

type runtimeSeed struct {
	version int64
	name    string
	digest  string
}

func inspectNextSeeds(ctx context.Context, conn *pgx.Conn, shape *SchemaShape, version int64) error {
	for _, probe := range []struct {
		first int64
		query string
	}{
		{119, `SELECT count(*)=1 FROM public.work_next_control WHERE singleton`},
		{119, `SELECT array_agg(feature::text ORDER BY feature COLLATE "C") IS NOT DISTINCT FROM
			ARRAY['annotations','desk','fresh_sessions','handover','proposal_files','push','regression','required_checks','snapshots','tracking']
			FROM public.work_next_policies`},
		{121, `SELECT count(*)=1 FROM public.interaction_receipt_control c
			JOIN public.work_mode m USING(deployment) WHERE c.singleton AND m.singleton`},
		{123, `SELECT count(*)=1 FROM public.work_preference_policy WHERE singleton`},
		{128, `SELECT count(*)=1 FROM public.work_source_policy WHERE singleton`},
	} {
		if version < probe.first {
			continue
		}
		var valid bool
		if err := conn.QueryRow(ctx, probe.query).Scan(&valid); err != nil {
			return fmt.Errorf("inspect collaboration %d seeds: %w", probe.first, err)
		}
		if !valid {
			shape.InvalidNextSeeds++
		}
	}
	return nil
}

const currentWireDigest = "4be9b2fe09eeedf0e37119075134064be88f93b301c502cdfa21a6cb978c6481"
const previousWireDigest = "3f84df167bbe211efdc6362ad5ec876aeedf881cbfb9677606982af63c7423e9"

var runtimeSeeds = []runtimeSeed{
	{66, "066_runtime_v2_deadline_reconciler", "60bef5cec7eeab563937187f48a458059995aebee161765032cddc17d0cdfa61"},
	{67, "067_runtime_v2_core_execution", "857598f6e8f07d87d1f7240e34d98f0911bf23e5204a865d282a6bcb7f52865f"},
	{70, "070_sdk_first_runtime_boundary", "fb92bb6ddbc65bd3353b5d7c63ad148dd510e4d0ac0a6ca6110461d91e2dec53"},
	{71, "071_runtime_attachment_generation", previousWireDigest},
	{73, "073_runtime_transport_observability", previousWireDigest},
	{75, "075_runtime_wire_compatibility", previousWireDigest},
	{76, "076_runtime_cancellation_terminal_reap", previousWireDigest},
	{77, "077_external_execution_cancellation", currentWireDigest},
	{79, "079_runtime_attempt_transport_evidence", currentWireDigest},
	{80, "080_runtime_attempt_transport_evidence", currentWireDigest},
	{95, "095_runtime_node_upgrade", currentWireDigest},
	{99, "099_runtime_node_upgrade_features", currentWireDigest},
	{100, "100_runtime_mtls_transition", currentWireDigest},
	{110, "110_agent_collaboration", currentWireDigest},
	{112, "112_interaction_requests", currentWireDigest},
}

func inspectRuntimeSeeds(ctx context.Context, conn *pgx.Conn, shape *SchemaShape, version int64) error {
	rows, err := conn.Query(ctx, `
        SELECT schema_version,migration_name,runtime_contract_id,runtime_contract_digest,is_current
        FROM public.runtime_schema_contracts ORDER BY schema_version
    `)
	if err != nil {
		return fmt.Errorf("inspect Runtime schema contracts: %w", err)
	}
	defer rows.Close()
	expected := coreCatalogs[version].RuntimeSchemas
	for rows.Next() {
		var seed runtimeSeed
		var contract string
		var current bool
		if err := rows.Scan(&seed.version, &seed.name, &contract, &seed.digest, &current); err != nil {
			return fmt.Errorf("read Runtime schema contract: %w", err)
		}
		position := shape.RuntimeSchemas
		shape.RuntimeSchemas++
		if position >= int64(len(runtimeSeeds)) || seed != runtimeSeeds[position] || contract != "openlinker.runtime.v2" || current != (shape.RuntimeSchemas == expected) {
			shape.MismatchedRuntimeSeeds++
			continue
		}
		if current {
			shape.CurrentRuntime++
		}
	}
	return rows.Err()
}

var coreCatalogs = map[int64]SchemaShape{
	86:  {Digest: CoreLegacyBridgeSchemaDigest, Tables: 69, Columns: 849, Constraints: 587, Indexes: 259, Triggers: 70, GuardFunctions: 65, RuntimeSchemas: 10},
	88:  {Digest: CoreReviewedBridgeSchemaDigest, Tables: 72, Columns: 905, Constraints: 615, Indexes: 265, Triggers: 70, GuardFunctions: 65, RuntimeSchemas: 10},
	91:  {Digest: CoreUpgradeSchemaDigest, Tables: 73, Columns: 916, Constraints: 626, Indexes: 267, Triggers: 70, GuardFunctions: 65, RuntimeSchemas: 10},
	92:  {Digest: CoreSkillPackagePredecessorDigest, Tables: 75, Columns: 944, Constraints: 641, Indexes: 272, Triggers: 70, GuardFunctions: 65, RuntimeSchemas: 10},
	93:  {Digest: CoreCLILoginPredecessorDigest, Tables: 79, Columns: 973, Constraints: 664, Indexes: 281, Triggers: 70, GuardFunctions: 65, RuntimeSchemas: 10},
	94:  {Digest: CoreNodeUpgradePredecessorDigest, Tables: 81, Columns: 990, Constraints: 670, Indexes: 286, Triggers: 70, GuardFunctions: 65, RuntimeSchemas: 10},
	95:  {Digest: CorePackagePublicationPredecessorDigest, Tables: 84, Columns: 1011, Constraints: 691, Indexes: 290, Triggers: 75, GuardFunctions: 68, RuntimeSchemas: 11},
	96:  {Digest: CoreResourceMetadataPredecessorDigest, Tables: 84, Columns: 1015, Constraints: 692, Indexes: 293, Triggers: 75, GuardFunctions: 68, RuntimeSchemas: 11},
	97:  {Digest: CoreMCPBindingPredecessorDigest, Tables: 85, Columns: 1020, Constraints: 698, Indexes: 294, Triggers: 75, GuardFunctions: 68, RuntimeSchemas: 11},
	98:  {Digest: CoreFeatureUpgradePredecessorDigest, Tables: 88, Columns: 1041, Constraints: 713, Indexes: 303, Triggers: 75, GuardFunctions: 68, RuntimeSchemas: 11},
	99:  {Digest: CoreAuthenticationPredecessorDigest, Tables: 88, Columns: 1043, Constraints: 714, Indexes: 303, Triggers: 75, GuardFunctions: 68, RuntimeSchemas: 12},
	100: {Digest: CoreSignalRetentionPredecessorDigest, Tables: 91, Columns: 1052, Constraints: 728, Indexes: 308, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	101: {Digest: CoreMCPTransportPredecessorDigest, Tables: 91, Columns: 1052, Constraints: 728, Indexes: 309, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	102: {Digest: CoreWorkflowAdmissionPredecessorDigest, Tables: 91, Columns: 1054, Constraints: 730, Indexes: 309, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	103: {Digest: CoreWorkflowAttemptsPredecessorDigest, Tables: 92, Columns: 1061, Constraints: 736, Indexes: 310, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	104: {Digest: CoreWorkflowVersionsPredecessorDigest, Tables: 94, Columns: 1097, Constraints: 761, Indexes: 316, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	105: {Digest: CoreWorkflowRevisionPredecessorDigest, Tables: 96, Columns: 1119, Constraints: 781, Indexes: 322, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	106: {Digest: CoreCatalogSourcesPredecessorDigest, Tables: 96, Columns: 1120, Constraints: 782, Indexes: 322, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	107: {Digest: CoreRegistryProjectionPredecessorDigest, Tables: 97, Columns: 1138, Constraints: 791, Indexes: 324, Triggers: 80, GuardFunctions: 72, RuntimeSchemas: 13},
	108: {Digest: CoreAgentPresencePredecessorDigest, Tables: 104, Columns: 1191, Constraints: 817, Indexes: 333, Triggers: 85, GuardFunctions: 79, RuntimeSchemas: 13},
	109: {Digest: CoreCollaborationPredecessorDigest, Tables: 106, Columns: 1207, Constraints: 829, Indexes: 339, Triggers: 86, GuardFunctions: 80, RuntimeSchemas: 13},
	110: {Digest: "c7a5b308496bb98f3dc6cd8626a0f9342ea8de028475570ca9536b0ab3862950", Tables: 112, Columns: 1257, Constraints: 877, Indexes: 357, Triggers: 95, GuardFunctions: 87, RuntimeSchemas: 14},
	111: {Digest: "bb2a57638d0f15c4775acb2d1972a09c01117490b8ec59e766e15c9326365b1d", Tables: 136, Columns: 1498, Constraints: 1026, Indexes: 442, Triggers: 103, GuardFunctions: 91, RuntimeSchemas: 14},
	112: {Digest: "ff76447a0ecc35b3cc9e888f99dd1f3e7db9e60a4a91d1ce51a5c4b1d0db2975", Tables: 140, Columns: 1540, Constraints: 1077, Indexes: 454, Triggers: 109, GuardFunctions: 96, RuntimeSchemas: 15},
	113: {Digest: "52fd9ea74180563fafb777f4f4294330edda4bfbd2a89b208bf57d15b8e7fa64", Tables: 147, Columns: 1605, Constraints: 1151, Indexes: 483, Triggers: 126, GuardFunctions: 109, RuntimeSchemas: 15},
	114: {Digest: "f4bcf2cc138d961f2758415782646ee4216fe31bceb8baac26fd9979d79ccd81", Tables: 157, Columns: 1706, Constraints: 1230, Indexes: 521, Triggers: 145, GuardFunctions: 119, RuntimeSchemas: 15},
	115: {Digest: "79912d6b4f15a1eb6732465ebd772d5cbc498746df3c5a2a0801918aebc162e1", Tables: 167, Columns: 1794, Constraints: 1323, Indexes: 559, Triggers: 147, GuardFunctions: 121, RuntimeSchemas: 15},
	116: {Digest: "f6991dc21401c9788a02e77383dd35cc8497ef0d5b6dd82e521b56e5b777a756", Tables: 172, Columns: 1849, Constraints: 1383, Indexes: 576, Triggers: 155, GuardFunctions: 127, RuntimeSchemas: 15},
	117: {Digest: "aab67fe2ec8f4c5872062be1d9deb89c4d1b849972936840262c645b6346ec4b", Tables: 186, Columns: 1979, Constraints: 1494, Indexes: 624, Triggers: 156, GuardFunctions: 128, RuntimeSchemas: 15},
	118: {Digest: "a67e646fd77712b8dcf4bb3217b62b662976a70b4e08ed87b9ca9d0fe5202545", Tables: 198, Columns: 2069, Constraints: 1586, Indexes: 651, Triggers: 159, GuardFunctions: 130, RuntimeSchemas: 15},
}
