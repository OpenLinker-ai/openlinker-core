package migrationinit

import (
	"strings"
	"testing"
)

func TestValidateCoreUp(t *testing.T) {
	tests := []struct {
		name      string
		snapshot  Snapshot
		wantNoop  bool
		wantError string
	}{
		{name: "fresh", snapshot: Snapshot{}},
		{name: "current", snapshot: currentCoreSnapshot(), wantNoop: true},
		{name: "agent presence predecessor", snapshot: agentPresencePredecessorCoreSnapshot()},
		{name: "agent presence predecessor drift", snapshot: withCoreDigest(agentPresencePredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "current version with agent presence predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), agentPresencePredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "agent presence predecessor with current shape", snapshot: withCoreState(currentCoreSnapshot(), MigrationTableState{Exists: true, Rows: 1, Version: CoreAgentPresencePredecessorVersion}), wantError: "fingerprint mismatch"},
		{name: "registry projection predecessor", snapshot: registryProjectionPredecessorCoreSnapshot()},
		{name: "registry projection predecessor drift", snapshot: withCoreDigest(registryProjectionPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "current version with registry projection predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), registryProjectionPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "catalog sources predecessor", snapshot: catalogSourcesPredecessorCoreSnapshot()},
		{name: "catalog sources predecessor drift", snapshot: withCoreDigest(catalogSourcesPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "current version with catalog sources predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), catalogSourcesPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "workflow revision predecessor", snapshot: workflowRevisionPredecessorCoreSnapshot()},
		{name: "workflow revision predecessor drift", snapshot: withCoreDigest(workflowRevisionPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "current version with workflow revision predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), workflowRevisionPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "workflow versions predecessor", snapshot: workflowVersionsPredecessorCoreSnapshot()},
		{name: "workflow versions predecessor drift", snapshot: withCoreDigest(workflowVersionsPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "workflow versions predecessor with current shape", snapshot: withCoreShape(workflowVersionsPredecessorCoreSnapshot(), currentCoreShape()), wantError: "fingerprint mismatch"},
		{name: "current version with workflow versions predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), workflowVersionsPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "workflow attempts predecessor", snapshot: workflowAttemptsPredecessorCoreSnapshot()},
		{name: "workflow attempts predecessor drift", snapshot: withCoreDigest(workflowAttemptsPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "workflow attempts predecessor with current shape", snapshot: withCoreShape(workflowAttemptsPredecessorCoreSnapshot(), currentCoreShape()), wantError: "fingerprint mismatch"},
		{name: "current version with workflow attempts predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), workflowAttemptsPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "workflow admission predecessor", snapshot: workflowAdmissionPredecessorCoreSnapshot()},
		{name: "workflow admission predecessor drift", snapshot: withCoreDigest(workflowAdmissionPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "workflow admission predecessor with current shape", snapshot: withCoreShape(workflowAdmissionPredecessorCoreSnapshot(), currentCoreShape()), wantError: "fingerprint mismatch"},
		{name: "current version with workflow admission predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), workflowAdmissionPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "mcp transport predecessor", snapshot: mcpTransportPredecessorCoreSnapshot()},
		{name: "mcp transport predecessor drift", snapshot: withCoreDigest(mcpTransportPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "mcp transport predecessor with current shape", snapshot: withCoreShape(mcpTransportPredecessorCoreSnapshot(), currentCoreShape()), wantError: "fingerprint mismatch"},
		{name: "current version with mcp transport predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), mcpTransportPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "signal retention predecessor", snapshot: signalRetentionPredecessorCoreSnapshot()},
		{name: "signal retention predecessor drift", snapshot: withCoreDigest(signalRetentionPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "signal retention predecessor with current shape", snapshot: withCoreShape(signalRetentionPredecessorCoreSnapshot(), currentCoreShape()), wantError: "fingerprint mismatch"},
		{name: "current version with signal retention predecessor shape", snapshot: withCoreShape(currentCoreSnapshot(), signalRetentionPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "signal retention predecessor callback invalid", snapshot: withCallbackOwnerIndexValidity(signalRetentionPredecessorCoreSnapshot(), false), wantError: "invalid callback index"},
		{name: "current with invalid Core index", snapshot: withInvalidCoreIndexes(currentCoreSnapshot(), 1), wantError: "invalid indexes"},
		{name: "predecessor with invalid Core index", snapshot: withInvalidCoreIndexes(signalRetentionPredecessorCoreSnapshot(), 1), wantError: "invalid indexes"},
		{name: "older predecessor with invalid Core index", snapshot: withInvalidCoreIndexes(upgradeableCoreSnapshot(), 2), wantError: "invalid indexes"},
		{name: "feature upgrade predecessor", snapshot: featureUpgradePredecessorCoreSnapshot()},
		{name: "feature upgrade predecessor drift", snapshot: withCoreDigest(featureUpgradePredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "supported predecessor", snapshot: upgradeableCoreSnapshot()},
		{name: "reviewed bridge predecessor", snapshot: reviewedBridgeCoreSnapshot()},
		{name: "resource metadata predecessor", snapshot: metadataPredecessorCoreSnapshot()},
		{name: "resource metadata predecessor drift", snapshot: withCoreDigest(metadataPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "resource metadata predecessor callback invalid", snapshot: withCallbackOwnerIndexValidity(metadataPredecessorCoreSnapshot(), false), wantError: "invalid callback index"},
		{name: "package publication predecessor", snapshot: publicationPredecessorCoreSnapshot()},
		{name: "package publication predecessor definition drift", snapshot: withCoreDigest(publicationPredecessorCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "package publication predecessor with current digest", snapshot: withCoreShape(publicationPredecessorCoreSnapshot(), currentCoreShape()), wantError: "fingerprint mismatch"},
		{name: "current version with predecessor digest", snapshot: withCoreShape(currentCoreSnapshot(), publicationPredecessorCoreSnapshot().CoreShape), wantError: "fingerprint mismatch"},
		{name: "package publication predecessor callback index invalid", snapshot: withCallbackOwnerIndexValidity(publicationPredecessorCoreSnapshot(), false), wantError: "invalid callback index"},
		{name: "reviewed legacy bridge predecessor", snapshot: legacyBridgeCoreSnapshot()},
		{name: "nonempty without bookkeeping", snapshot: Snapshot{NonBookkeepingObjects: 1}, wantError: "requires an empty database"},
		{name: "Cloud bookkeeping before Core", snapshot: Snapshot{Cloud: MigrationTableState{Exists: true, Rows: 1, Version: CloudVersion}}, wantError: "Cloud migration bookkeeping"},
		{name: "legacy", snapshot: withCoreState(currentCoreSnapshot(), MigrationTableState{Exists: true, Rows: 1, Version: 81}), wantError: "unsupported"},
		{name: "predecessor definition drift", snapshot: withCoreDigest(upgradeableCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "reviewed bridge definition drift", snapshot: withCoreDigest(reviewedBridgeCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "reviewed legacy bridge definition drift", snapshot: withCoreDigest(legacyBridgeCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "dirty", snapshot: withCoreState(currentCoreSnapshot(), MigrationTableState{Exists: true, Rows: 1, Version: CoreVersion, Dirty: true}), wantError: "dirty"},
		{name: "malformed", snapshot: withCoreState(currentCoreSnapshot(), MigrationTableState{Exists: true, Rows: 2}), wantError: "exactly one"},
		{name: "partial current", snapshot: withCoreShape(currentCoreSnapshot(), SchemaShape{Tables: 69}), wantError: "fingerprint mismatch"},
		{name: "definition drift with stable counts", snapshot: withCoreDigest(currentCoreSnapshot(), "wrong"), wantError: "fingerprint mismatch"},
		{name: "invalid callback owner index", snapshot: withCallbackOwnerIndexValidity(currentCoreSnapshot(), false), wantError: "idx_task_callback_subscriptions_owner is missing or invalid"},
		{name: "historical Browser Agent not backfilled", snapshot: withUnclassifiedBrowserAgents(currentCoreSnapshot(), 1), wantError: "backfill is incomplete"},
		{name: "unknown public relation", snapshot: withRelationCount(currentCoreSnapshot(), 76), wantError: "ownership mismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			noop, err := tt.snapshot.ValidateCoreUp()
			if noop != tt.wantNoop {
				t.Fatalf("noop = %v, want %v", noop, tt.wantNoop)
			}
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("error = %v, want contains %q", err, tt.wantError)
			}
		})
	}
}

func TestValidateCloudUp(t *testing.T) {
	fresh := currentCoreSnapshot()
	current := fresh
	current.Cloud = MigrationTableState{Exists: true, Rows: 1, Version: CloudVersion}
	current.CloudShape = currentCloudShape()
	current.NonBookkeepingObjects = current.CoreShape.Tables + current.CloudShape.Tables

	tests := []struct {
		name      string
		snapshot  Snapshot
		wantNoop  bool
		wantError string
	}{
		{name: "fresh after current Core", snapshot: fresh},
		{name: "current", snapshot: current, wantNoop: true},
		{name: "current Cloud accepts exact Core predecessor preflight", snapshot: upgradeableCloudSnapshot(current), wantNoop: true},
		{name: "current Cloud accepts exact Core 100 predecessor preflight", snapshot: signalRetentionPredecessorCloudSnapshot(current), wantNoop: true},
		{name: "Core 100 predecessor before fresh Cloud", snapshot: signalRetentionPredecessorCoreSnapshot(), wantError: "complete its supported migration"},
		{name: "Core invalid index", snapshot: withInvalidCoreIndexes(current, 1), wantError: "invalid indexes"},
		{name: "Core predecessor invalid index", snapshot: withInvalidCoreIndexes(signalRetentionPredecessorCloudSnapshot(current), 1), wantError: "invalid indexes"},
		{name: "current Cloud accepts exact reviewed Core bridge preflight", snapshot: reviewedBridgeCloudSnapshot(current), wantNoop: true},
		{name: "current Cloud accepts exact reviewed legacy Core bridge preflight", snapshot: legacyBridgeCloudSnapshot(current), wantNoop: true},
		{name: "Core missing", snapshot: Snapshot{}, wantError: "current Core"},
		{name: "Core legacy", snapshot: withCoreState(fresh, MigrationTableState{Exists: true, Rows: 1, Version: 81}), wantError: "current Core"},
		{name: "Core predecessor", snapshot: withCoreShape(withCoreState(fresh, MigrationTableState{Exists: true, Rows: 1, Version: CoreUpgradeVersion}), upgradeableCoreShape()), wantError: "complete its supported migration"},
		{name: "Core Browser backfill incomplete", snapshot: withUnclassifiedBrowserAgents(current, 1), wantError: "backfill is incomplete"},
		{name: "partial without bookkeeping", snapshot: withCloudShape(fresh, SchemaShape{Tables: 1}), wantError: "partial or legacy"},
		{name: "obsolete table", snapshot: withObsoleteCloud(fresh, 1), wantError: "partial or legacy"},
		{name: "Cloud legacy", snapshot: withCloudState(current, MigrationTableState{Exists: true, Rows: 1, Version: 54}), wantError: "unsupported"},
		{name: "Cloud dirty", snapshot: withCloudState(current, MigrationTableState{Exists: true, Rows: 1, Version: CloudVersion, Dirty: true}), wantError: "dirty"},
		{name: "Cloud malformed", snapshot: withCloudState(current, MigrationTableState{Exists: true, Rows: 0}), wantError: "exactly one"},
		{name: "Core callback owner index invalid", snapshot: withCallbackOwnerIndexValidity(current, false), wantError: "idx_task_callback_subscriptions_owner is missing or invalid"},
		{name: "Cloud schema drift", snapshot: withCloudShape(current, SchemaShape{Tables: 7, Constraints: 71, Indexes: 30, Triggers: 5, GuardFunctions: 1}), wantError: "fingerprint mismatch"},
		{name: "Cloud definition drift with stable counts", snapshot: withCloudDigest(current, "wrong"), wantError: "fingerprint mismatch"},
		{name: "unknown public relation", snapshot: withRelationCount(current, 83), wantError: "ownership mismatch"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			noop, err := tt.snapshot.ValidateCloudUp()
			if noop != tt.wantNoop {
				t.Fatalf("noop = %v, want %v", noop, tt.wantNoop)
			}
			if tt.wantError == "" {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tt.wantError) {
				t.Fatalf("error = %v, want contains %q", err, tt.wantError)
			}
		})
	}
}

func currentCoreSnapshot() Snapshot {
	return Snapshot{
		Core:                    MigrationTableState{Exists: true, Rows: 1, Version: CoreVersion},
		CoreShape:               currentCoreShape(),
		NonBookkeepingObjects:   currentCoreShape().Tables,
		CallbackOwnerIndexValid: true,
	}
}

func currentCoreShape() SchemaShape {
	return CurrentCoreShape()
}

func presenceCoreShape() SchemaShape {
	return SchemaShape{
		Digest: CoreCollaborationPredecessorDigest,
		Tables: 106, Columns: 1207, GuardFunctions: 80,
		Constraints:       829,
		Indexes:           339,
		Triggers:          86,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    13,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
}

// signalRetentionPredecessorCoreSnapshot is the exact 100 schema: 101 adds
// only the published-signal retention index.
func signalRetentionPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreSignalRetentionPredecessorVersion
	s.CoreShape.Digest = CoreSignalRetentionPredecessorDigest
	s.CoreShape.Tables = 91
	s.CoreShape.Constraints = 728
	s.CoreShape.Indexes = 308
	s.NonBookkeepingObjects = 91
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1052
	s.CoreShape.GuardFunctions = 72
	return s
}

// mcpTransportPredecessorCoreSnapshot is the exact 101 schema: 102 adds only
// the two Agent MCP transport columns and their CHECK constraints.
func mcpTransportPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreMCPTransportPredecessorVersion
	s.CoreShape.Digest = CoreMCPTransportPredecessorDigest
	s.CoreShape.Tables = 91
	s.CoreShape.Constraints = 728
	s.CoreShape.Indexes = 309
	s.NonBookkeepingObjects = 91
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1052
	s.CoreShape.GuardFunctions = 72
	return s
}

// workflowRevisionPredecessorCoreSnapshot is the exact 105 schema: 106 adds
// only the run revision column.
func workflowRevisionPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreWorkflowRevisionPredecessorVersion
	s.CoreShape.Digest = CoreWorkflowRevisionPredecessorDigest
	s.CoreShape.Tables = 96
	s.CoreShape.Constraints = 781
	s.CoreShape.Indexes = 322
	s.NonBookkeepingObjects = 96
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1119
	s.CoreShape.GuardFunctions = 72
	return s
}

func agentPresencePredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreAgentPresencePredecessorVersion
	s.CoreShape.Digest = CoreAgentPresencePredecessorDigest
	s.CoreShape.Tables = 104
	s.CoreShape.Constraints = 817
	s.CoreShape.Indexes = 333
	s.CoreShape.Triggers = 85
	s.NonBookkeepingObjects = 104
	s.CoreShape.Columns = 1191
	s.CoreShape.GuardFunctions = 79
	return s
}

func registryProjectionPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreRegistryProjectionPredecessorVersion
	s.CoreShape.Digest = CoreRegistryProjectionPredecessorDigest
	s.CoreShape.Tables = 97
	s.CoreShape.Constraints = 791
	s.CoreShape.Indexes = 324
	s.CoreShape.Triggers = 80
	s.NonBookkeepingObjects = 97
	s.CoreShape.Columns = 1138
	s.CoreShape.GuardFunctions = 72
	return s
}

func catalogSourcesPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreCatalogSourcesPredecessorVersion
	s.CoreShape.Digest = CoreCatalogSourcesPredecessorDigest
	s.CoreShape.Tables = 96
	s.CoreShape.Constraints = 782
	s.CoreShape.Indexes = 322
	s.NonBookkeepingObjects = 96
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1120
	s.CoreShape.GuardFunctions = 72
	return s
}

// workflowVersionsPredecessorCoreSnapshot is the exact 104 schema: 105 adds
// the workflow version tables and the version foreign keys.
func workflowVersionsPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreWorkflowVersionsPredecessorVersion
	s.CoreShape.Digest = CoreWorkflowVersionsPredecessorDigest
	s.CoreShape.Tables = 94
	s.CoreShape.Constraints = 761
	s.CoreShape.Indexes = 316
	s.NonBookkeepingObjects = 94
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1097
	s.CoreShape.GuardFunctions = 72
	return s
}

// workflowAttemptsPredecessorCoreSnapshot is the exact 103 schema: 104 adds
// the workflow attempt, logical node and stop tables and columns.
func workflowAttemptsPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreWorkflowAttemptsPredecessorVersion
	s.CoreShape.Digest = CoreWorkflowAttemptsPredecessorDigest
	s.CoreShape.Tables = 92
	s.CoreShape.Constraints = 736
	s.CoreShape.Indexes = 310
	s.NonBookkeepingObjects = 92
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1061
	s.CoreShape.GuardFunctions = 72
	return s
}

// workflowAdmissionPredecessorCoreSnapshot is the exact 102 schema: 103 adds
// the workflow_admission table and the cancellation request columns.
func workflowAdmissionPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.Core.Version = CoreWorkflowAdmissionPredecessorVersion
	s.CoreShape.Digest = CoreWorkflowAdmissionPredecessorDigest
	s.CoreShape.Tables = 91
	s.CoreShape.Constraints = 730
	s.CoreShape.Indexes = 309
	s.NonBookkeepingObjects = 91
	s.CoreShape.Triggers = 80
	s.CoreShape.Columns = 1054
	s.CoreShape.GuardFunctions = 72
	return s
}

func signalRetentionPredecessorCloudSnapshot(current Snapshot) Snapshot {
	predecessor := signalRetentionPredecessorCoreSnapshot()
	// The predecessor lacks the tables added after it, so the public relation
	// count shrinks by the same amount.
	current.NonBookkeepingObjects -= current.CoreShape.Tables - predecessor.CoreShape.Tables
	current.Core = predecessor.Core
	current.CoreShape = predecessor.CoreShape
	return current
}

func withInvalidCoreIndexes(snapshot Snapshot, count int64) Snapshot {
	snapshot.InvalidCoreIndexes = count
	return snapshot
}

func authenticationPredecessorCoreShape() SchemaShape {
	shape := presenceCoreShape()
	shape.Digest = CoreAuthenticationPredecessorDigest
	shape.Tables = 88
	shape.Constraints = 714
	shape.Indexes = 303
	shape.Triggers = 75
	shape.RuntimeSchemas = 12
	shape.Columns = 1043
	shape.GuardFunctions = 68
	return shape
}

func publicationPredecessorCoreSnapshot() Snapshot {
	shape := authenticationPredecessorCoreShape()
	shape.Digest = CorePackagePublicationPredecessorDigest
	shape.RuntimeSchemas = 11
	shape.Tables = 84
	shape.Constraints = 691
	shape.Indexes = 290
	shape.Columns = 1011
	shape.GuardFunctions = 68
	return Snapshot{
		Core:                    MigrationTableState{Exists: true, Rows: 1, Version: CorePackagePublicationPredecessorVersion},
		CoreShape:               shape,
		NonBookkeepingObjects:   84,
		CallbackOwnerIndexValid: true,
	}
}

func upgradeableCoreSnapshot() Snapshot {
	return Snapshot{
		Core: MigrationTableState{
			Exists:  true,
			Rows:    1,
			Version: CoreUpgradeVersion,
		},
		CoreShape:             upgradeableCoreShape(),
		NonBookkeepingObjects: 73,
	}
}

func upgradeableCoreShape() SchemaShape {
	return SchemaShape{
		Digest: CoreUpgradeSchemaDigest,
		Tables: 73, Columns: 916, GuardFunctions: 65,
		Constraints:       626,
		Indexes:           267,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
}

func reviewedBridgeCoreSnapshot() Snapshot {
	return Snapshot{
		Core: MigrationTableState{
			Exists:  true,
			Rows:    1,
			Version: CoreReviewedBridgeVersion,
		},
		CoreShape:             reviewedBridgeCoreShape(),
		NonBookkeepingObjects: 72,
	}
}

func reviewedBridgeCoreShape() SchemaShape {
	return SchemaShape{
		Digest: CoreReviewedBridgeSchemaDigest,
		Tables: 72, Columns: 905, GuardFunctions: 65,
		Constraints:       615,
		Indexes:           265,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
}

func legacyBridgeCoreSnapshot() Snapshot {
	return Snapshot{
		Core: MigrationTableState{
			Exists:  true,
			Rows:    1,
			Version: CoreLegacyBridgeVersion,
		},
		CoreShape:             legacyBridgeCoreShape(),
		NonBookkeepingObjects: 69,
	}
}

func legacyBridgeCoreShape() SchemaShape {
	return SchemaShape{
		Digest: CoreLegacyBridgeSchemaDigest,
		Tables: 69, Columns: 849, GuardFunctions: 65,
		Constraints:       587,
		Indexes:           259,
		Triggers:          70,
		CoreIdentities:    1,
		RuntimeControls:   1,
		RuntimeSchemas:    10,
		CurrentRuntime:    1,
		RuntimeWires:      5,
		CurrentWire:       1,
		PreviousWire:      1,
		BuiltInSkills:     30,
		BuiltInSkillCases: 15,
	}
}

func upgradeableCloudSnapshot(current Snapshot) Snapshot {
	current.Core = MigrationTableState{
		Exists:  true,
		Rows:    1,
		Version: CoreUpgradeVersion,
	}
	current.CoreShape = upgradeableCoreShape()
	current.NonBookkeepingObjects = 80
	return current
}

func reviewedBridgeCloudSnapshot(current Snapshot) Snapshot {
	current.Core = MigrationTableState{
		Exists:  true,
		Rows:    1,
		Version: CoreReviewedBridgeVersion,
	}
	current.CoreShape = reviewedBridgeCoreShape()
	current.NonBookkeepingObjects = 79
	return current
}

func legacyBridgeCloudSnapshot(current Snapshot) Snapshot {
	current.Core = MigrationTableState{
		Exists:  true,
		Rows:    1,
		Version: CoreLegacyBridgeVersion,
	}
	current.CoreShape = legacyBridgeCoreShape()
	current.NonBookkeepingObjects = 76
	return current
}

func currentCloudShape() SchemaShape {
	return SchemaShape{Digest: CloudSchemaDigest, Tables: 7, Columns: 103, Constraints: 72, Indexes: 30, Triggers: 5, GuardFunctions: 1}
}

func withCoreState(snapshot Snapshot, state MigrationTableState) Snapshot {
	snapshot.Core = state
	return snapshot
}

func withCloudState(snapshot Snapshot, state MigrationTableState) Snapshot {
	snapshot.Cloud = state
	return snapshot
}

func withCoreShape(snapshot Snapshot, shape SchemaShape) Snapshot {
	snapshot.CoreShape = shape
	return snapshot
}

func withCloudShape(snapshot Snapshot, shape SchemaShape) Snapshot {
	snapshot.CloudShape = shape
	return snapshot
}

func withCoreDigest(snapshot Snapshot, digest string) Snapshot {
	snapshot.CoreShape.Digest = digest
	return snapshot
}

func withCloudDigest(snapshot Snapshot, digest string) Snapshot {
	snapshot.CloudShape.Digest = digest
	return snapshot
}

func withRelationCount(snapshot Snapshot, count int64) Snapshot {
	snapshot.NonBookkeepingObjects = count
	return snapshot
}

func withCallbackOwnerIndexValidity(snapshot Snapshot, valid bool) Snapshot {
	snapshot.CallbackOwnerIndexValid = valid
	return snapshot
}

func withObsoleteCloud(snapshot Snapshot, count int64) Snapshot {
	snapshot.ObsoleteCloudObjects = count
	return snapshot
}

func withUnclassifiedBrowserAgents(snapshot Snapshot, count int64) Snapshot {
	snapshot.UnclassifiedBrowserAgents = count
	return snapshot
}

func metadataPredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.CoreShape = authenticationPredecessorCoreShape()
	s.Core.Version = CoreResourceMetadataPredecessorVersion
	s.CoreShape.Digest = CoreResourceMetadataPredecessorDigest
	s.CoreShape.RuntimeSchemas = 11
	s.CoreShape.Tables = 84
	s.CoreShape.Constraints = 692
	s.CoreShape.Indexes = 293
	s.NonBookkeepingObjects = 84
	s.CoreShape.Columns = 1015
	s.CoreShape.GuardFunctions = 68
	return s
}

func featureUpgradePredecessorCoreSnapshot() Snapshot {
	s := currentCoreSnapshot()
	s.CoreShape = presenceCoreShape()
	s.CoreShape = authenticationPredecessorCoreShape()
	s.NonBookkeepingObjects = 88
	s.Core.Version = CoreFeatureUpgradePredecessorVersion
	s.CoreShape.Digest = CoreFeatureUpgradePredecessorDigest
	s.CoreShape.Constraints = 713
	s.CoreShape.RuntimeSchemas = 11
	s.CoreShape.Columns = 1041
	s.CoreShape.GuardFunctions = 68
	return s
}
