package collaboration

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"image/png"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/labstack/echo/v4"
)

const (
	fileChunkBytes = 1 << 20
	fileMaxBytes   = 10 << 20
	fileMaxTotal   = 25 << 20
	fileMaxCount   = 5
	fileMaxPixels  = 16 << 20
	fileScanPolicy = 1
	fileBodyKey    = "collaboration.file.chunk"
)

func fileChunkCount(size int64) int64 {
	if size <= 0 || size > fileMaxBytes {
		return 0
	}
	return (size + fileChunkBytes - 1) / fileChunkBytes
}

func fileChunkLength(size, index int64) int64 {
	if index < 0 || index >= fileChunkCount(size) {
		return 0
	}
	return min(fileChunkBytes, size-index*fileChunkBytes)
}

func fileChunkIndex(index string) int64 {
	if len(index) != 1 || index[0] < '0' || index[0] > '9' {
		return -1
	}
	return int64(index[0] - '0')
}

func fileNameAllowed(name string) bool {
	clean := strings.TrimSpace(name)
	return validText(name, 120) && clean != "." && clean != ".." && !strings.ContainsAny(name, "/\\") &&
		!strings.ContainsFunc(name, func(r rune) bool { return unicode.IsControl(r) || unicode.Is(unicode.Bidi_Control, r) })
}

func fileHashAllowed(hash string) bool {
	if len(hash) != sha256.Size*2 {
		return false
	}
	for _, c := range hash {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}

func fileDigest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func fileExpiry(value string) (time.Time, bool) {
	if !datePattern.MatchString(value) || strings.HasSuffix(value, "-00:00") {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, value)
	return t.UTC(), err == nil && t.Year() > 0 && t.UTC().Year() <= 9999
}

func fileCovers(expires, now time.Time, due *time.Time) bool {
	return !expires.Before(now.Add(7*24*time.Hour)) && (due == nil || !expires.Before(due.Add(24*time.Hour)))
}

func fileReadChunk(r io.Reader, declared int64) ([]byte, int) {
	if declared > fileChunkBytes {
		return nil, http.StatusRequestEntityTooLarge
	}
	data, err := io.ReadAll(io.LimitReader(r, fileChunkBytes+1))
	if len(data) > fileChunkBytes {
		return nil, http.StatusRequestEntityTooLarge
	}
	if err != nil {
		return nil, http.StatusBadRequest
	}
	if len(data) == 0 || declared >= 0 && int64(len(data)) != declared {
		return nil, http.StatusUnprocessableEntity
	}
	return data, 0
}

func fileChunkInput(h echo.Context, condition string) (M, error) {
	req := h.Request()
	if len(req.Header.Values("Content-Type")) != 1 || !strings.EqualFold(req.Header.Get("Content-Type"), "application/octet-stream") ||
		len(req.Header.Values("Content-Encoding")) != 0 || req.Body == nil {
		return nil, fail(415, "invalid_chunk_encoding")
	}
	index := fileChunkIndex(h.Param("index"))
	if index < 0 || !conditionOK("C", condition) || condition == "C0" {
		return nil, fail(422, "invalid_chunk")
	}
	generation, err := strconv.ParseInt(condition[1:], 10, 64)
	if err != nil {
		return nil, fail(422, "invalid_chunk")
	}
	data, code := fileReadChunk(req.Body, req.ContentLength)
	if code != 0 {
		return nil, fail(code, "invalid_chunk_length")
	}
	h.Set(fileBodyKey, data)
	return M{"upload_generation": generation, "offset": index * fileChunkBytes, "length": int64(len(data)), "sha256": fileDigest(data)}, nil
}

func fileScanContent(mediaType string, raw []byte) bool {
	if len(raw) == 0 || len(raw) > fileMaxBytes {
		return false
	}
	switch mediaType {
	case "text/plain":
		if !utf8.Valid(raw) || !strings.HasPrefix(http.DetectContentType(raw), "text/plain") {
			return false
		}
		for len(raw) > 0 {
			r, n := utf8.DecodeRune(raw)
			if unicode.IsControl(r) && r != '\t' && r != '\n' && r != '\r' {
				return false
			}
			raw = raw[n:]
		}
		return true
	case "image/png":
		conf, err := png.DecodeConfig(bytes.NewReader(raw))
		if err != nil || conf.Width <= 0 || conf.Height <= 0 || conf.Width > fileMaxPixels/conf.Height {
			return false
		}
		reader := bytes.NewReader(raw)
		_, err = png.Decode(reader)
		return err == nil && reader.Len() == 0
	default:
		return false
	}
}
