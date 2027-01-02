package runtime

import (
	"io"
	"slices"
	"strings"

	"github.com/google/uuid"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
)

type WorkSessionFile struct {
	ID, Name string
}

func (s *Service) workSessionBinder() attachment.RunBinder {
	if s != nil {
		switch binder := s.attachments.(type) {
		case attachment.RunBinder:
			return binder
		case *attachment.RunBinder:
			if binder != nil {
				return *binder
			}
		}
	}
	return attachment.RunBinder{}
}

func (s *Service) WorkSessionUploads(owner uuid.UUID, values []any) bool {
	binder := s.workSessionBinder()
	if binder.Store == nil || owner == uuid.Nil || len(values) == 0 || len(values) > attachment.MaxPerRun {
		return false
	}
	for _, v := range values {
		link, ok := v.(string)
		if !ok || binder.Links.Token(link) == "" {
			return false
		}
	}
	ids, err := binder.CheckRunInput(owner, map[string]any{"file_urls": values})
	return err == nil && len(ids) == len(values)
}

func (s *Service) workSessionBoundFiles(owner, run uuid.UUID, input map[string]any, visit func(WorkSessionFile, string)) {
	binder := s.workSessionBinder()
	if binder.Store == nil || owner == uuid.Nil || run == uuid.Nil {
		return
	}
	keys := make([]string, 0, len(input))
	for key := range input {
		if attachment.IsAttachmentField(key) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	seen := make(map[string]bool)
	for _, key := range keys {
		values, ok := input[key].([]any)
		if !ok {
			values = []any{input[key]}
		}
		for _, value := range values {
			link, _ := value.(string)
			token := binder.Links.Token(strings.TrimSpace(link))
			if token == "" || seen[token] {
				continue
			}
			seen[token] = true
			meta, err := binder.Store.Lookup(token)
			if err != nil || meta.Owner != owner.String() || meta.RunID != run.String() {
				continue
			}
			id, err := uuid.Parse(meta.ID)
			if err == nil {
				visit(WorkSessionFile{ID: id.String(), Name: meta.Filename}, token)
			}
		}
	}
}

func (s *Service) WorkSessionFiles(owner, run uuid.UUID, input map[string]any) []WorkSessionFile {
	var files []WorkSessionFile
	s.workSessionBoundFiles(owner, run, input, func(file WorkSessionFile, _ string) {
		files = append(files, file)
	})
	return files
}

func (s *Service) OpenWorkSessionFile(owner, run uuid.UUID, input map[string]any, id string) (io.ReadCloser, error) {
	var token string
	s.workSessionBoundFiles(owner, run, input, func(file WorkSessionFile, t string) {
		if file.ID == id {
			token = t
		}
	})
	if token == "" {
		return nil, attachment.ErrNotFound
	}
	meta, reader, err := s.workSessionBinder().Store.Open(token)
	if err != nil {
		return nil, err
	}
	if meta.Owner != owner.String() || meta.RunID != run.String() {
		_ = reader.Close()
		return nil, attachment.ErrNotFound
	}
	return reader, nil
}
