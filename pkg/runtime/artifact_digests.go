package runtime

import (
	"maps"
	"reflect"
	"slices"
)

var artifactDigestKeys = []string{
	"parts_sha256", "partsSha256", "chunk_sha256", "chunkSha256", "chunk_parts_sha256", "chunkPartsSha256",
	"payload_sha256", "declared_sha256", "checksum_status", "last_parts_sha256", "last_checksum_status",
}

func withoutDigests(object map[string]any) map[string]any {
	out := maps.Clone(object)
	for _, key := range artifactDigestKeys {
		delete(out, key)
	}
	return out
}

// withoutStaleDigests 去掉已被过滤的片段的校验值和校验结果，它们描述的是原文。
func withoutStaleDigests(stored, filtered map[string]any) map[string]any {
	storedChunks := interfaceSliceFromAny(stored["chunks"])
	chunks := slices.Clone(interfaceSliceFromAny(filtered["chunks"]))
	if len(chunks) == 0 || reflect.DeepEqual(storedChunks, chunks) {
		return filtered
	}
	out := maps.Clone(filtered)
	for i, item := range chunks {
		chunk, ok := item.(map[string]any)
		if !ok || (i < len(storedChunks) && len(chunks) == len(storedChunks) && reflect.DeepEqual(storedChunks[i], item)) {
			continue
		}
		chunks[i] = withoutDigests(chunk)
		if i == len(chunks)-1 {
			out = withoutDigests(out)
		}
	}
	out["chunks"] = chunks
	return out
}
