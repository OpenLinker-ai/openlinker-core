package migrationinit

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"

	migratefile "github.com/golang-migrate/migrate/v4/source/file"
)

type SourceFile struct {
	Name   string
	SHA256 string
}

type measuredMigration struct {
	version    int64
	source     SourceFile
	downSHA256 string
	shape      SchemaShape
	tables     []string
}

func init() {
	for _, row := range nextMigrations {
		coreMigrationSources[row.version] = row.source
		coreCatalogs[row.version] = row.shape
		coreTables = append(coreTables, row.tables...)
	}
}

func ValidateCoreSource(sourceURL string) error {
	return ValidateSource(sourceURL, "Core", CoreLegacyBridgeVersion, CoreVersion, coreMigrationSources)
}

func ValidateSource(sourceURL, owner string, first, last int64, files map[int64]SourceFile) error {
	if first < 1 || last < first || last-first+1 != int64(len(files)) {
		return fmt.Errorf("invalid %s migration manifest", owner)
	}
	source, err := (&migratefile.File{}).Open(sourceURL)
	if err != nil {
		return fmt.Errorf("open %s migrations: %w", owner, err)
	}
	defer source.Close()
	version, err := source.First()
	for want := first; want <= last; want++ {
		if err != nil || version != uint(want) {
			return fmt.Errorf("%s migration %03d is missing or out of order", owner, want)
		}
		body, name, openErr := source.ReadUp(version)
		if openErr != nil {
			return fmt.Errorf("read %s migration %03d: %w", owner, version, openErr)
		}
		hash := sha256.New()
		_, readErr := io.Copy(hash, body)
		closeErr := body.Close()
		if err := errors.Join(readErr, closeErr); err != nil {
			return fmt.Errorf("read %s migration %03d: %w", owner, version, err)
		}
		expected, known := files[want]
		if !known || expected.Name != name || fmt.Sprintf("%x", hash.Sum(nil)) != expected.SHA256 {
			return fmt.Errorf("%s migration %03d has an unexpected name or checksum", owner, version)
		}
		version, err = source.Next(version)
	}
	if err == nil {
		return fmt.Errorf("unexpected %s migration %03d beyond version %03d", owner, version, last)
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("read %s migration list: %w", owner, err)
	}
	return nil
}

var coreMigrationSources = map[int64]SourceFile{
	86:  {"current_schema_init", "0e0c47b8e214567c1241f0565178682e3da57ea4c9b3df8ea75451e69c9bab31"},
	87:  {"browser_agent_execution_profile", "38a7b9351e283df8f86837e91bdb6786fa07e2f61855c6d0d40a3e2b74152bf4"},
	88:  {"browser_human_control", "909a862210db78b5b60742964c7b7e71a800295ef280ff9a19462fe311789e56"},
	89:  {"user_jwt_token_version", "4a6470320a7e634e335807127d73e243a0ae5586c53fc85ed8d4c4e795940abf"},
	90:  {"task_callback_owner_index", "d30ac59553781d10861ea8b24ec68a7fa3e5673de9948cad20d37ab30330832c"},
	91:  {"browser_interaction_policy", "43035586fe9198affa361cbcfad8227185888831cb8327f133784801ba28a077"},
	92:  {"browser_observation_audit", "bd999be177fa9ea93243ffc89e5b06c0a63c72221d6510bab856a109afdbf7cf"},
	93:  {"skill_packages", "769d67a7ed747daf9e657d63213c3818b708313c92d2a2cb80e3c0b470730a95"},
	94:  {"cli_login", "c61b09a1856b53f34fd3023732241a4baa20b40d75719475789059789c240b57"},
	95:  {"runtime_node_upgrade", "1843ab2c6a4b0696676b274e96c948d88dd9fd9fce33c2991135a37cbd180bdd"},
	96:  {"skill_package_publication", "1c803f7ac766d65f5c3a25cf4bb679a026b941b004eddbc2a893f728edd54678"},
	97:  {"resource_metadata", "654406a08fc86ff8ce2d1696f78fc3db70385409c008456af2fc241b6fd95d4a"},
	98:  {"agent_mcp_bindings", "1db8d55aee6f6a12a74c6c9381918a4af63379563247931ecca5bf07d5f2fcab"},
	99:  {"runtime_node_upgrade_features", "9a27b12496dad463cdf1e180ba65be5d1aed46a4c89eafaa303d028e4411403c"},
	100: {"runtime_mtls_transition", "473d32ceb0dafa229f3697cfc5ace17cf6d3df78c2ba0d470b5ed3f8bf82d896"},
	101: {"runtime_signal_outbox_retention", "c24c247f631055d86e4adb736a7d4a65bfdef99034b8f83c47de99d89b865d7f"},
	102: {"agent_mcp_transport", "1698229dd33896d38adf053043b959102c9cb79dfa03fae8c3cce8ba6921800b"},
	103: {"workflow_admission_drain", "79f056994cffa9a6ddc614ba27f2a35693a3774a289792a9c9d7f074a996643f"},
	104: {"workflow_execution_attempts", "a53807414100c7a0fbcb8f8b9e95afab24301e42777cffeda25166bc36f69fc9"},
	105: {"workflow_versions", "2b0143634d5ae53b1fc8b8436e326d8cfaf1731a5a6a3e5ea5fafa683b38ccaa"},
	106: {"workflow_run_revision", "d3c5524cf732af30130b2788e5c2de9682ec20f2b21847bd097c0834d827f4e9"},
	107: {"registry_catalog_sources", "5057500984f2ee770017cfc98e7d3b84ce89d8068e34157e110807c4924d7387"},
	108: {"registry_projection", "e73778083479b8de9524ab6926ec5e939e5de8face90d6ade96bc8d8107e413d"},
	109: {"agent_presence_notifications", "2e40f74cac8215815656bb78c78809079399ea3f3a3dbec68a357539daea086f"},
	110: {"agent_collaboration", "d10801838981488a85cba7b94e408c8d4b703e31a6a74b994d35691f4899ce64"},
	111: {"work_items", "05a02f09afac93b0e98a06a7913a03314ff0189cc7e1fddec0984911d5131c78"},
	112: {"interaction_requests", "8d945b61d661f0d57ae930c7af852908ec1503f1bc562c769c85ddb70bd8933e"},
	113: {"work_sessions", "e993ed928576d2ff223665ae370a58ee507d8fea92f818a78cedd9722fd695c2"},
	114: {"work_flows", "0c8aacb816a7d4e71a2fadeaedf42d04f4bf6ff1bc496a595ed6d3ecbaba987b"},
	115: {"work_parts", "3234bbbd4ca9b6ce34ee6c9f8f37ce64ec41cd68acd5fcc002bcddf18a2e8c21"},
	116: {"work_files", "ac1b043873a6eeb83dd9bd043e59183c220654a63c3c699bb873fb9871990c55"},
	117: {"work_plans", "efa9c1a4fe28f1797f9738179f64ec6223259e6c49e255acd003891c3de1c253"},
	118: {"work_inbox", "7ada6033d62577adadeca4c0cba7193c180c3e0d6e0299fd5a4f6b7cf7b7a45e"},
}
