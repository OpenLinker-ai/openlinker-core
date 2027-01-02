package collaboration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/labstack/echo/v4"
)

func TestFilesRequirementsAndReferences(t *testing.T) {
	brief := M{"criteria": []any{M{"id": "K1", "text": "one"}, M{"id": "K2", "text": "two"}}}
	need := func(k string, n any) M { return M{"criterion_id": k, "min_count": n} }
	one := need("K1", json.Number("1"))
	for n, bad := range []any{
		nil, true, M{}, []any{nil}, []any{M{}}, []any{need("K1", "1")}, []any{need("K1", json.Number("0"))},
		[]any{need("K1", json.Number("-1"))}, []any{need("K1", json.Number("1.5"))}, []any{need("K3", json.Number("1"))},
		[]any{one, one}, []any{one, need("K2", json.Number("5"))}, []any{M{"criterion_id": "K1", "min_count": json.Number("1"), "other": true}},
	} {
		if _, err := fileRequirements(brief, M{"file_requirements": bad}); err == nil {
			t.Errorf("accepted invalid file requirements at %d", n)
		}
	}
	for _, ext := range []M{{}, {"file_requirements": []any{}}} {
		if req, err := fileRequirements(brief, ext); err != nil || len(req) != 0 {
			t.Errorf("rejected plain-text configuration: %v", err)
		}
	}
	req, err := fileRequirements(brief, M{"file_requirements": []any{one, need("K2", json.Number("4"))}})
	if err != nil || req["K1"] != 1 || req["K2"] != 4 {
		t.Fatalf("valid requirements rejected: %v", err)
	}
	fid := id()
	ref := M{"file_id": fid, "criterion_id": "K1", "version": json.Number("4")}
	for n, bad := range []any{nil, 1, M{}, []any{M{}}, []any{ref, ref}, []any{M{"file_id": fid, "criterion_id": "K1", "version": json.Number("0")}},
		[]any{M{"file_id": "bad", "criterion_id": "K1", "version": json.Number("1")}}, []any{M{"file_id": fid, "criterion_id": "K1", "version": json.Number("1"), "name": "new"}}} {
		if _, err := fileReferences(M{"files": bad}); err == nil {
			t.Errorf("accepted invalid refs at %d", n)
		}
	}
	refs, err := fileReferences(M{"files": []any{ref}})
	if err != nil || len(refs) != 1 || refs[0].ID != fid || refs[0].Version != 4 || refs[0].CriterionID != "K1" {
		t.Fatalf("valid file reference failed: %v", err)
	}
}

func filesTestReady(now time.Time, itemID, lead string) *fileRecord {
	readyUntil := now.Add(24 * time.Hour)
	scannedAt := now.Add(-time.Second)
	return &fileRecord{ID: id(), ItemID: itemID, LeadTerm: lead, TargetVersion: 2, CriterionID: "K1", Name: "evidence.txt",
		MediaType: "text/plain", ByteSize: 5 << 20, SHA256: filesTestHash([]byte("evidence")), Generation: 1,
		Version: 4, ObjectID: id(), Status: "ready", Availability: "available", ScanVersion: 1,
		ScannedAt: &scannedAt, ReadyUntil: &readyUntil, ExpiresAt: now.Add(7 * 24 * time.Hour)}
}

func TestFilesWholeSelection(t *testing.T) {
	now := time.Date(2030, 1, 2, 0, 0, 0, 0, time.UTC)
	itemID, lead := id(), id()
	required := map[string]int64{"K1": 2, "K2": 3}
	byID := map[string]*fileRecord{}
	var refs []fileReference
	for n := 0; n < 5; n++ {
		record := filesTestReady(now, itemID, lead)
		if n >= 2 {
			record.CriterionID = "K2"
		}
		refs = append(refs, fileReference{ID: record.ID, Version: record.Version, CriterionID: record.CriterionID})
		byID[record.ID] = record
	}
	check := func(requirements map[string]int64, selections []fileReference, at time.Time) ([]any, error) {
		return fileCheckSelection(requirements, selections, byID, itemID, lead, 2, at, nil)
	}
	files, err := check(required, refs, now)
	if err != nil || len(files) != 5 {
		t.Fatalf("five objects exactly 25 MiB rejected: %v", err)
	}
	for n, v := range files {
		m, ok := v.(M)
		if !ok || !exact(m, "file_id", "version", "criterion_id", "name", "media_type", "size", "sha256", "expires_at", "chunk_count") || str(m, "file_id") != refs[n].ID {
			t.Fatal("manifest shape, scope, or order changed")
		}
	}
	if _, err := check(required, refs, now.Add(time.Microsecond)); err == nil {
		t.Fatal("submission reused preview eligibility")
	}
	if _, err := check(required, nil, now); err == nil {
		t.Fatal("required evidence omitted")
	}
	if _, err := check(required, refs[:4], now); err == nil {
		t.Fatal("per-criterion requirement was dropped")
	}
	if _, err := check(nil, refs[:4], now); err != nil {
		t.Fatal(err)
	}
	if _, err := check(nil, nil, now); err != nil {
		t.Fatal(err)
	}
	record := byID[refs[0].ID]
	original := *record
	for label, mutate := range map[string]func(*fileRecord){
		"wrong-version":      func(f *fileRecord) { f.Version++ },
		"wrong-criterion":    func(f *fileRecord) { f.CriterionID = "K2" },
		"other-item":         func(f *fileRecord) { f.ItemID = id() },
		"new-lead":           func(f *fileRecord) { f.LeadTerm = id() },
		"different-delivery": func(f *fileRecord) { f.TargetVersion++ },
		"scan-pending":       func(f *fileRecord) { f.Status = "scanning" },
		"already-bound":      func(f *fileRecord) { f.Status = "bound" },
		"unavailable":        func(f *fileRecord) { f.Availability = "unknown" },
		"wrong-scan":         func(f *fileRecord) { f.ScanVersion = 0 },
		"too-many-bytes":     func(f *fileRecord) { f.ByteSize++ },
		"ready-window":       func(f *fileRecord) { f.ReadyUntil = &now },
	} {
		*record = original
		mutate(record)
		if _, err := check(required, refs, now); err == nil {
			t.Errorf("accepted %s", label)
		}
	}
	*record = original
	if _, err := check(nil, append(refs, refs[0]), now); err == nil {
		t.Fatal("accepted six objects")
	}
	if _, err := check(nil, []fileReference{refs[0], refs[0]}, now); err == nil {
		t.Fatal("counted one file twice")
	}
	delete(byID, refs[0].ID)
	if _, err := check(nil, refs, now); err == nil {
		t.Fatal("accepted missing object")
	}
}

func TestFilesTimingAndWitness(t *testing.T) {
	now := time.Date(2031, 5, 6, 17, 0, 0, 0, time.UTC)
	f := filesTestReady(now, id(), id())
	f.UploadUntil = now
	f.ScanUntil = &now
	for _, tc := range []struct{ state, want string }{{"reserved", "expired"}, {"uploaded", "expired"}, {"scanning", "rejected"}, {"ready", "expired"}, {"bound", "bound"}} {
		f.Status = tc.state
		f.ReadyUntil = &now
		if got := f.stage(now); got != tc.want {
			t.Errorf("%s at equality = %s", tc.state, got)
		}
		if got := f.stage(now.Add(-time.Microsecond)); got != tc.state {
			t.Errorf("%s closed early", tc.state)
		}
	}
	f.Status = "bound"
	f.ExpiresAt = now.Add(time.Second)
	w := f.witness(now)
	if !w.covers(f, now) || !w.covers(f, now.Add(time.Second-time.Microsecond)) || w.covers(f, f.ExpiresAt) || w.covers(f, now.Add(-time.Microsecond)) {
		t.Fatal("witness validity must cover only locked time before expiry")
	}
	f.ExpiresAt = now.Add(7 * 24 * time.Hour)
	w = f.witness(now)
	if w.covers(f, now.Add(time.Minute)) {
		t.Fatal("stale proof still accepted")
	}
	original := *f
	for label, mutate := range map[string]func(*fileRecord){
		"storage":    func(r *fileRecord) { r.ObjectID = id() },
		"file":       func(r *fileRecord) { r.ID = id() },
		"generation": func(r *fileRecord) { r.Generation++ },
		"version":    func(r *fileRecord) { r.Version++ },
		"content":    func(r *fileRecord) { r.SHA256 = filesTestHash(nil) },
		"scan":       func(r *fileRecord) { r.ScanVersion++ },
		"deadline":   func(r *fileRecord) { r.ExpiresAt = r.ExpiresAt.Add(time.Second) },
		"unknown":    func(r *fileRecord) { r.Availability = "unknown" },
		"missing":    func(r *fileRecord) { r.Availability = "missing" },
		"revoked":    func(r *fileRecord) { r.Availability = "revoked" },
	} {
		*f = original
		mutate(f)
		if w.covers(f, now) {
			t.Errorf("witness accepted %s", label)
		}
	}
}

func filesTestHTTP(index string, data []byte) echo.Context {
	req := httptest.NewRequest(http.MethodPut, "/items/test/files/test/chunks/"+index, bytes.NewReader(data))
	req.Header.Set("Content-Type", "application/octet-stream")
	h := echo.New().NewContext(req, httptest.NewRecorder())
	h.SetParamNames("index")
	h.SetParamValues(index)
	return h
}

func TestFilesBinaryTicketBinding(t *testing.T) {
	data := bytes.Repeat([]byte{'x'}, 1<<20)
	h := filesTestHTTP("1", data)
	got, err := fileChunkInput(h, "C7")
	if err != nil || !exact(got, "upload_generation", "offset", "length", "sha256") || num(got, "upload_generation") != 7 || num(got, "offset") != 1<<20 || num(got, "length") != 1<<20 || str(got, "sha256") != filesTestHash(data) {
		t.Fatalf("actual chunk metadata failed: %v", err)
	}
	for n, opt := range []struct {
		index, cond, mime, encoding string
		size                        int
	}{
		{"0", "U1", "application/octet-stream", "", 1}, {"0", "C0", "application/octet-stream", "", 1}, {"00", "C1", "application/octet-stream", "", 1},
		{"0", "C01", "application/octet-stream", "", 1}, {"0", "C1", "text/plain", "", 1}, {"0", "C1", "application/octet-stream", "gzip", 1},
		{"0", "C1", "application/octet-stream", "", 0}, {"0", "C1", "application/octet-stream", "", (1 << 20) + 1},
	} {
		h := filesTestHTTP(opt.index, bytes.Repeat([]byte{'x'}, opt.size))
		h.Request().Header.Set("Content-Type", opt.mime)
		if opt.encoding != "" {
			h.Request().Header.Set("Content-Encoding", opt.encoding)
		}
		if _, err := fileChunkInput(h, opt.cond); err == nil {
			t.Errorf("invalid transfer case %d accepted", n)
		}
	}
}

func TestFilesTransferShape(t *testing.T) {
	for _, size := range []int64{1, (1 << 20) - 1, 1 << 20, (1 << 20) + 1, 10 << 20} {
		record := &fileRecord{Generation: 8, ByteSize: size}
		for index := int64(0); index < fileChunkCount(size); index++ {
			meta := M{"upload_generation": json.Number("8"), "length": json.Number(strconv.FormatInt(fileChunkLength(size, index), 10)), "offset": json.Number(strconv.FormatInt(index<<20, 10)), "sha256": strings.Repeat("a", 64)}
			if err := fileValidateChunk(record, index, meta); err != nil {
				t.Errorf("valid %d/%d: %v", size, index, err)
			}
			for key, v := range map[string]any{"upload_generation": json.Number("7"), "length": json.Number("0"), "offset": json.Number("1"), "sha256": "bad", "extra": true} {
				bad := M{}
				for k, a := range meta {
					bad[k] = a
				}
				bad[key] = v
				if fileValidateChunk(record, index, bad) == nil {
					t.Errorf("accepted %s: %s", key, fmt.Sprint(v))
				}
			}
		}
	}
}
