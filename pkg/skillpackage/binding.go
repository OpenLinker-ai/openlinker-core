package skillpackage

import (
	"context"
	"errors"
	"slices"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Binding struct {
	BindingID uuid.UUID `json:"binding_id"`
	PackageID uuid.UUID `json:"package_id"`
	VersionID uuid.UUID `json:"version_id"`
	Status    string    `json:"status"`
	Created   bool      `json:"-"`
}

func (h *Handler) BindVersion(ctx context.Context, uid, agentID, packageID, versionID uuid.UUID, expected *string) (Binding, error) {
	out := Binding{PackageID: packageID, VersionID: versionID}
	err := pgx.BeginFunc(ctx, h.pool, func(tx pgx.Tx) error {
		mode, err := ownedAgent(ctx, tx, agentID, uid, true)
		if err != nil {
			return err
		}
		if err := checkBindingExpectation(ctx, tx, agentID, packageID, expected); err != nil {
			return err
		}
		var active bool
		if err := tx.QueryRow(ctx, `SELECT lifecycle_status='active' FROM agents WHERE id=$1`, agentID).Scan(&active); err != nil {
			return err
		}
		if !active {
			return packageError("AGENT_DISABLED", "enable the Agent before associating a package")
		}
		if mode != "runtime" {
			return packageError("HOST_INCOMPATIBLE", "this Agent does not support managed skill packages")
		}
		var providers []string
		if err = tx.QueryRow(ctx, `SELECT v.providers FROM skill_package_versions v JOIN skill_packages p ON p.id=v.package_id WHERE p.id=$1 AND p.owner_user_id=$2 AND v.id=$3`, packageID, uid, versionID).Scan(&providers); err != nil {
			return err
		}
		hosts, err := packageHosts(ctx, tx, agentID, false)
		if err != nil {
			return err
		}
		if !anyPackageHost(hosts, [][]string{providers}) {
			return packageError("HOST_INCOMPATIBLE", "the Agent's execution environment is incompatible with this version")
		}
		requirements, err := packageRequirements(ctx, tx, agentID, packageID)
		if err != nil {
			return err
		}
		if !anyPackageHost(hosts, append(requirements, providers)) {
			return packageError("COMBINATION_INCOMPATIBLE", "no single execution session can load the selected package combination")
		}
		var count int
		if err = tx.QueryRow(ctx, `SELECT count(*) FROM agent_skill_package_bindings WHERE agent_id=$1 AND package_id<>$2`, agentID, packageID).Scan(&count); err != nil {
			return err
		}
		if count >= MaxBindings {
			return packageError("BINDING_LIMIT", "an Agent can bind at most 5 packages")
		}
		var existing uuid.UUID
		err = tx.QueryRow(ctx, `SELECT binding_id FROM agent_skill_package_bindings WHERE agent_id=$1 AND package_id=$2`, agentID, packageID).Scan(&existing)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		out.Created = errors.Is(err, pgx.ErrNoRows)
		if _, err = tx.Exec(ctx, `INSERT INTO agent_skill_package_bindings(agent_id,package_id,version_id,binding_id) VALUES($1,$2,$3,$4)
   ON CONFLICT(agent_id,package_id) DO UPDATE SET version_id=EXCLUDED.version_id,binding_id=EXCLUDED.binding_id,status='pending',error_code='',last_run_id=NULL,loaded_at=NULL,updated_at=now()
   WHERE agent_skill_package_bindings.version_id<>EXCLUDED.version_id`, agentID, packageID, versionID, uuid.New()); err != nil {
			return err
		}
		return tx.QueryRow(ctx, `SELECT binding_id,status FROM agent_skill_package_bindings WHERE agent_id=$1 AND package_id=$2`, agentID, packageID).Scan(&out.BindingID, &out.Status)
	})
	if err != nil {
		return Binding{}, databaseError(err)
	}
	return out, nil
}

func (h *Handler) HostProviders(ctx context.Context, agentID uuid.UUID) ([]string, error) {
	hosts, err := packageHosts(ctx, h.pool, agentID, false)
	if err != nil {
		return nil, databaseError(err)
	}
	providers := []string{}
	for _, host := range hosts {
		for _, provider := range host.providers {
			if !slices.Contains(providers, provider) {
				providers = append(providers, provider)
			}
		}
	}
	slices.Sort(providers)
	return providers, nil
}

func (h *Handler) FindRegistryImport(ctx context.Context, uid uuid.UUID, registryURL, entry, version string) (ImportResult, string, bool, error) {
	var result ImportResult
	var sourceDigest string
	err := h.pool.QueryRow(ctx, `SELECT p.id,v.id,v.digest,v.source_registry_digest FROM skill_packages p JOIN skill_package_versions v ON v.package_id=p.id
 WHERE p.owner_user_id=$1 AND v.source_kind='registry' AND v.source_registry_url=$2 AND v.source_registry_entry=$3 AND v.source_registry_version=$4
 ORDER BY v.created_at,v.id LIMIT 1`, uid, registryURL, entry, version).Scan(&result.PackageID, &result.VersionID, &result.Digest, &sourceDigest)
	if errors.Is(err, pgx.ErrNoRows) {
		return ImportResult{}, "", false, nil
	}
	if err != nil {
		return ImportResult{}, "", false, databaseError(err)
	}
	return result, sourceDigest, true, nil
}
