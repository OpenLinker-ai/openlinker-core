package collaboration

import "time"

const (
	fileProofDuration  = 5 * time.Second
	fileStorageTimeout = 3 * time.Second
)

type fileRecord struct {
	ID, ItemID, LeadTerm                       string
	TargetVersion                              int64
	CriterionID, Name, MediaType               string
	ByteSize                                   int64
	SHA256, ObjectID                           string
	Generation, Version                        int64
	Status                                     string
	CreatedAt, UploadUntil, ExpiresAt          time.Time
	ScanUntil, ScannedAt, ReadyUntil, ClosedAt *time.Time
	ScanVersion                                int64
	Availability                               string
	AvailabilityVersion                        int64
	FactOrder                                  int64
	UnavailableAt, ReleasedAt                  *time.Time
}

type fileReference struct {
	ID          string
	CriterionID string
	Version     int64
}

func fileHasCriterion(brief M, key string) bool {
	if key == "" {
		return false
	}
	for _, entry := range list(brief, "criteria") {
		criterion, ok := entry.(M)
		if ok && str(criterion, "id") == key {
			return true
		}
	}
	return false
}

func fileRequirements(brief, extensions M) (map[string]int64, error) {
	required := make(map[string]int64)
	if _, ok := extensions["file_requirements"]; !ok {
		return required, nil
	}
	rules := list(extensions, "file_requirements")
	if rules == nil || len(rules) > fileMaxCount {
		return nil, fail(422, "invalid_file_requirements")
	}
	var total int64
	for _, v := range rules {
		m, _ := v.(M)
		k, n := str(m, "criterion_id"), num(m, "min_count")
		if !exact(m, "criterion_id", "min_count") || n < 1 || n > fileMaxCount || required[k] > 0 || !fileHasCriterion(brief, k) {
			return nil, fail(422, "invalid_file_requirements")
		}
		total += n
		if total > fileMaxCount {
			return nil, fail(422, "invalid_file_requirements")
		}
		required[k] = n
	}
	return required, nil
}

func fileReferences(extensions M) ([]fileReference, error) {
	if _, ok := extensions["files"]; !ok {
		return nil, nil
	}
	entries := list(extensions, "files")
	if entries == nil || len(entries) > fileMaxCount {
		return nil, fail(422, "invalid_file_list")
	}
	refs := make([]fileReference, 0, len(entries))
	seen := make(map[string]bool)
	for _, v := range entries {
		m, _ := v.(M)
		r := fileReference{ID: str(m, "file_id"), CriterionID: str(m, "criterion_id"), Version: num(m, "version")}
		if !exact(m, "file_id", "criterion_id", "version") || !isID(r.ID) || r.CriterionID == "" || r.Version < 1 || seen[r.ID] {
			return nil, fail(422, "invalid_file_list")
		}
		seen[r.ID] = true
		refs = append(refs, r)
	}
	return refs, nil
}

func fileValidateChunk(f *fileRecord, index int64, m M) error {
	if !exact(m, "upload_generation", "offset", "length", "sha256") || !fileHashAllowed(str(m, "sha256")) {
		return fail(422, "invalid_chunk")
	}
	if num(m, "upload_generation") != f.Generation {
		return fail(409, "stale_upload")
	}
	length := num(m, "length")
	if length > fileChunkBytes {
		return fail(413, "chunk_too_large")
	}
	if length <= 0 || fileChunkLength(f.ByteSize, index) != length || num(m, "offset") != index*fileChunkBytes {
		return fail(422, "invalid_chunk")
	}
	return nil
}

func (f *fileRecord) stage(now time.Time) string {
	switch f.Status {
	case "reserved", "uploaded":
		if !now.Before(f.UploadUntil) || !now.Before(f.ExpiresAt) {
			return "expired"
		}
	case "scanning":
		if f.ScanUntil == nil || !now.Before(*f.ScanUntil) || !now.Before(f.ExpiresAt) {
			return "rejected"
		}
	case "ready":
		if f.ReadyUntil == nil || !now.Before(*f.ReadyUntil) || !now.Before(f.ExpiresAt) {
			return "expired"
		}
		if f.Availability == "missing" || f.Availability == "revoked" {
			return "rejected"
		}
	}
	return f.Status
}

func (f *fileRecord) availability(now time.Time) string {
	if !now.Before(f.ExpiresAt) {
		return "expired"
	}
	if f.ReleasedAt != nil && f.Availability == "available" {
		return "missing"
	}
	if f.Availability == "available" && (f.ScanVersion != fileScanPolicy || f.ScannedAt == nil) {
		return "unknown"
	}
	return f.Availability
}

func (f *fileRecord) manifest() M {
	return M{"file_id": f.ID, "version": f.Version, "criterion_id": f.CriterionID, "name": f.Name,
		"media_type": f.MediaType, "size": f.ByteSize, "sha256": f.SHA256, "expires_at": f.ExpiresAt.UTC().Format(time.RFC3339Nano),
		"chunk_count": fileChunkCount(f.ByteSize)}
}

func fileCheckSelection(required map[string]int64, refs []fileReference, records map[string]*fileRecord, itemID, leadTerm string, target int64, now time.Time, due *time.Time) ([]any, error) {
	if len(refs) > fileMaxCount {
		return nil, fail(422, "invalid_file_list")
	}
	selected := make([]any, 0, len(refs))
	seen := make(map[string]bool)
	counts := make(map[string]int64)
	var total int64
	for _, r := range refs {
		f := records[r.ID]
		if seen[r.ID] {
			return nil, fail(422, "invalid_file_list")
		}
		if f == nil || f.ID != r.ID || f.ItemID != itemID || f.LeadTerm != leadTerm {
			return nil, fail(404, "unavailable")
		}
		if f.TargetVersion != target || f.Version != r.Version || f.CriterionID != r.CriterionID ||
			f.stage(now) != "ready" || f.availability(now) != "available" || f.ObjectID == "" || f.ByteSize < 1 || f.ByteSize > fileMaxBytes {
			return nil, fail(409, "file_unavailable")
		}
		if !fileCovers(f.ExpiresAt, now, due) {
			return nil, fail(409, "file_expiry_too_soon")
		}
		total += f.ByteSize
		if total > fileMaxTotal {
			return nil, fail(413, "files_too_large")
		}
		seen[r.ID] = true
		counts[r.CriterionID]++
		selected = append(selected, f.manifest())
	}
	for k, n := range required {
		if counts[k] < n {
			return nil, fail(422, "file_requirement_unmet")
		}
	}
	return selected, nil
}

type fileWitness struct {
	id, objectID, sha256                                  string
	generation, version, scanVersion, availabilityVersion int64
	start, end, expires                                   time.Time
}

func (f *fileRecord) witness(at time.Time) fileWitness {
	end := at.Add(fileProofDuration)
	if f.ExpiresAt.Before(end) {
		end = f.ExpiresAt
	}
	if f.availability(at) != "available" {
		end = at
	}
	return fileWitness{id: f.ID, objectID: f.ObjectID, sha256: f.SHA256, generation: f.Generation, version: f.Version,
		scanVersion: f.ScanVersion, availabilityVersion: f.AvailabilityVersion, start: at, end: end, expires: f.ExpiresAt}
}

func (w fileWitness) covers(f *fileRecord, at time.Time) bool {
	return w.matches(f) && !at.Before(w.start) && at.Before(w.end) && f.availability(at) == "available"
}

func (w fileWitness) matches(f *fileRecord) bool {
	return f != nil && w.id == f.ID && w.objectID == f.ObjectID && w.sha256 == f.SHA256 && w.generation == f.Generation &&
		w.version == f.Version && w.scanVersion == f.ScanVersion && w.availabilityVersion == f.AvailabilityVersion && w.expires.Equal(f.ExpiresAt)
}
