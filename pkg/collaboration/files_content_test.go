package collaboration

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/color"
	"image/png"
	"io"
	"strings"
	"testing"
	"time"
)

func filesTestPNG(t *testing.T) []byte {
	t.Helper()
	im := image.NewNRGBA(image.Rect(0, 0, 3, 2))
	im.Set(1, 1, color.NRGBA{R: 147, G: 139, B: 28, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, im); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestFilesChunkGeometry(t *testing.T) {
	const mb = 1 << 20
	for _, test := range []struct {
		size  int64
		count int64
		last  int64
	}{
		{0, 0, 0}, {-1, 0, 0}, {1, 1, 1}, {mb - 1, 1, mb - 1}, {mb, 1, mb},
		{mb + 1, 2, 1}, {10 * mb, 10, mb}, {10*mb + 1, 0, 0}, {1 << 62, 0, 0},
	} {
		if got := fileChunkCount(test.size); got != test.count {
			t.Fatalf("size %d chunk count %d, want %d", test.size, got, test.count)
		}
		if got := fileChunkLength(test.size, test.count-1); got != test.last {
			t.Fatalf("size %d last bytes %d, want %d", test.size, got, test.last)
		}
		for n := int64(-1); n <= test.count; n++ {
			want := int64(mb)
			if n < 0 || n >= test.count {
				want = 0
			} else if n == test.count-1 {
				want = test.last
			}
			if got := fileChunkLength(test.size, n); got != want {
				t.Fatalf("size %d index %d = %d bytes, want %d", test.size, n, got, want)
			}
		}
	}
	for _, index := range []string{"", "-1", "-0", "+1", " 0", "01", "10", "1.0", "1e0", "١", "99999999999999999999999"} {
		if fileChunkIndex(index) != -1 {
			t.Errorf("accepted invalid index %q", index)
		}
	}
	if fileChunkIndex("0") != 0 || fileChunkIndex("9") != 9 {
		t.Fatal("rejected canonical index")
	}
}

func TestFilesNamesHashesAndTime(t *testing.T) {
	for _, name := range []string{"", " ", ".", "..", "a/b", "a\\b", "a\x00b", "name\n", "\u202eexe", "\x7f", string([]byte{255}), strings.Repeat("仓", 121)} {
		if fileNameAllowed(name) {
			t.Errorf("accepted unsafe name %q", name)
		}
	}
	for _, name := range []string{"a", "仓库 01.txt", strings.Repeat("仓", 120)} {
		if !fileNameAllowed(name) {
			t.Errorf("rejected name %q", name)
		}
	}
	hash := filesTestHash([]byte("a"))
	if !fileHashAllowed(hash) || fileHashAllowed(strings.ToUpper(hash)) || fileHashAllowed(hash[:63]) || fileHashAllowed(strings.Repeat("g", 64)) || fileHashAllowed(hash+"0") {
		t.Fatal("noncanonical SHA-256 validation")
	}
	for _, value := range []string{"", "2031-10-20", "2031-10-20T20:00:00", "2031-10-20T20:00:00.1234567Z", "2031-10-20T20:00:00,1Z", "2031-10-20T20:00:00+24:10", "2031-10-20T20:00:00+01:61"} {
		if _, ok := fileExpiry(value); ok {
			t.Errorf("accepted expiry %q", value)
		}
	}
	t0, ok := fileExpiry("2031-10-20T20:00:00.123456+08:00")
	if !ok || !t0.Equal(time.Date(2031, 10, 20, 12, 0, 0, 123456000, time.UTC)) {
		t.Fatalf("wrong expiry %v", t0)
	}
	if !fileCovers(t0.Add(7*24*time.Hour), t0, nil) || fileCovers(t0.Add(7*24*time.Hour), t0.Add(time.Microsecond), nil) {
		t.Fatal("seven-day equality or submit recheck failed")
	}
	due := t0.Add(21 * 24 * time.Hour)
	expiry := due.Add(24 * time.Hour)
	if !fileCovers(expiry, t0, &due) || fileCovers(expiry.Add(-time.Microsecond), t0, &due) {
		t.Fatal("business deadline not independently enforced")
	}
	yesterday := t0.Add(-24 * time.Hour)
	if fileCovers(t0.Add(24*time.Hour), t0, &yesterday) {
		t.Fatal("past due date weakened seven-day rule")
	}
}

func TestFilesIsolationAndFormat(t *testing.T) {
	goodPNG := filesTestPNG(t)
	badCRC := bytes.Clone(goodPNG)
	badCRC[len(badCRC)-1] ^= 1
	hugePNG := bytes.Clone(goodPNG)
	binary.BigEndian.PutUint32(hugePNG[16:20], 1<<28)
	binary.BigEndian.PutUint32(hugePNG[29:33], crc32.ChecksumIEEE(hugePNG[12:29]))
	split := append(bytes.Repeat([]byte{'x'}, (1<<20)-1), []byte("证据\r\n")...)
	for _, test := range []struct {
		label   string
		mime    string
		content []byte
		ok      bool
	}{
		{"utf8", "text/plain", []byte("中文\tOK\r\n"), true},
		{"split-codepoint", "text/plain", split, true},
		{"one-byte", "text/plain", []byte(" "), true},
		{"max-text", "text/plain", bytes.Repeat([]byte{'A'}, 10<<20), true},
		{"over-size", "text/plain", bytes.Repeat([]byte{'A'}, (10<<20)+1), false},
		{"empty", "text/plain", nil, false},
		{"bad-utf8", "text/plain", []byte{0xff, 0xfe, 1, 2}, false},
		{"nul", "text/plain", []byte{'a', 0, 'b'}, false},
		{"terminal-control", "text/plain", []byte("ok\x1b[2J"), false},
		{"png", "image/png", goodPNG, true},
		{"caption-swap", "text/plain", goodPNG, false},
		{"mime-swap", "image/png", []byte("text"), false},
		{"bad-crc", "image/png", badCRC, false},
		{"truncated", "image/png", goodPNG[:len(goodPNG)-4], false},
		{"suffix", "image/png", append(bytes.Clone(goodPNG), '!'), false},
		{"unbounded-raster", "image/png", hugePNG, false},
		{"unknown", "application/octet-stream", goodPNG, false},
		{"executable", "text/html", []byte("<title>hi</title>"), false},
	} {
		t.Run(test.label, func(t *testing.T) {
			if got := fileScanContent(test.mime, test.content); got != test.ok {
				t.Fatalf("verdict %v, want %v", got, test.ok)
			}
		})
	}
}

func TestFilesBoundedReader(t *testing.T) {
	const maxBytes = 1 << 20
	data := bytes.Repeat([]byte{'x'}, maxBytes+1)
	for _, test := range []struct {
		n        int
		declared int64
		want     int
	}{
		{1, 1, 0}, {0, 0, 422}, {0, -1, 422}, {maxBytes, -1, 0}, {maxBytes, maxBytes, 0},
		{maxBytes + 1, -1, 413}, {maxBytes + 1, 1, 413}, {1, maxBytes + 1, 413}, {1, 2, 422}, {2, 1, 422},
	} {
		p, code := fileReadChunk(bytes.NewReader(data[:test.n]), test.declared)
		if code != test.want || (code == 0 && !bytes.Equal(p, data[:test.n])) || (code != 0 && p != nil) {
			t.Fatalf("length %d declared %d returned %d bytes and code %d", test.n, test.declared, len(p), code)
		}
	}
	p, code := fileReadChunk(io.MultiReader(strings.NewReader("partial"), filesBrokenReader{}), -1)
	if p != nil || code == 0 {
		t.Fatal("partial stream acknowledged")
	}
}

type filesBrokenReader struct{}

func (filesBrokenReader) Read([]byte) (int, error) { return 0, io.ErrUnexpectedEOF }
