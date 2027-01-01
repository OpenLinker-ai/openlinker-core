package collaboration

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image/png"
	"io"
	"os"
	"os/exec"
	"runtime"
	"runtime/debug"
	"time"

	"github.com/jackc/pgx/v5"
)

const proposalScanArg = "--openlinker-proposal-png-1"

var proposalScanCapacity = make(chan struct{}, 2)

func init() {
	if len(os.Args) == 2 && os.Args[1] == proposalScanArg {
		os.Exit(proposalPNGProcess())
	}
}

type proposalBuffer struct{ bytes.Buffer }

func (b *proposalBuffer) Write(p []byte) (int, error) {
	if len(p) > fileMaxBytes-b.Len() {
		return 0, errors.New("image exceeds limit")
	}
	return b.Buffer.Write(p)
}

func proposalPNGProcess() int {
	runtime.GOMAXPROCS(1)
	debug.SetMemoryLimit(192 << 20)
	raw, err := io.ReadAll(io.LimitReader(os.Stdin, fileMaxBytes+1))
	if err != nil || !proposalStaticPNG(raw) {
		return 1
	}
	conf, err := png.DecodeConfig(bytes.NewReader(raw))
	if err != nil || conf.Width <= 0 || conf.Height <= 0 || conf.Width > 16000000/conf.Height {
		return 1
	}
	r := bytes.NewReader(raw)
	img, err := png.Decode(r)
	if err != nil || r.Len() != 0 {
		return 1
	}
	var buf proposalBuffer
	if png.Encode(&buf, img) != nil || buf.Len() == 0 {
		return 1
	}
	if _, err = os.Stdout.Write(buf.Bytes()); err != nil {
		return 1
	}
	return 0
}

func proposalStaticPNG(raw []byte) bool {
	if len(raw) < 45 || len(raw) > fileMaxBytes || string(raw[:8]) != "\x89PNG\r\n\x1a\n" {
		return false
	}
	data := raw[8:]
	for i := 0; i < 65536 && len(data) >= 12; i++ {
		n := int64(binary.BigEndian.Uint32(data))
		if n > int64(len(data)-12) {
			return false
		}
		end := 8 + int(n)
		name := string(data[4:8])
		if i == 0 && (name != "IHDR" || n != 13) || i > 0 && name == "IHDR" ||
			crc32.ChecksumIEEE(data[4:end]) != binary.BigEndian.Uint32(data[end:end+4]) {
			return false
		}
		switch name {
		case "acTL", "fcTL", "fdAT":
			return false
		case "IEND":
			return n == 0 && end+4 == len(data)
		}
		data = data[end+4:]
	}
	return false
}

func proposalNormalize(ctx context.Context, media string, raw []byte) ([]byte, error) {
	if media == "text/plain" && fileScanContent(media, raw) {
		return raw, nil
	}
	if media != "image/png" || !proposalStaticPNG(raw) {
		return nil, fail(422, "invalid_material")
	}
	select {
	case proposalScanCapacity <- struct{}{}:
		defer func() { <-proposalScanCapacity }()
	default:
		return nil, retryAfter(2)
	}
	self, err := os.Executable()
	if err != nil {
		return nil, fail(503, "inspection_unavailable")
	}
	ctx, stop := context.WithTimeout(ctx, 12*time.Second)
	defer stop()
	cmd := exec.CommandContext(ctx, self, proposalScanArg)
	cmd.Env = []string{"GOMAXPROCS=1", "GOMEMLIMIT=192MiB"}
	cmd.Stdin = bytes.NewReader(raw)
	var out proposalBuffer
	cmd.Stdout = &out
	if err = cmd.Run(); err != nil {
		var rejected *exec.ExitError
		if errors.As(err, &rejected) && rejected.ExitCode() == 1 {
			return nil, fail(422, "invalid_material")
		}
		return nil, fail(503, "inspection_unavailable")
	}
	if !proposalStaticPNG(out.Bytes()) {
		return nil, fail(422, "invalid_material")
	}
	return out.Bytes(), nil
}

type proposalChecked struct {
	upload, digest, media string
	revision              int64
	content               []byte
	rejection             error
}

func proposalInspect(c *command) error {
	uid := str(c.target, "upload_id")
	if !isID(uid) {
		return sessionUnavailable()
	}
	var raw []byte
	p := &proposalChecked{upload: uid}
	err := c.pool.QueryRow(c.ctx, `SELECT u.digest,u.media_type,u.revision,
		(SELECT string_agg(k.content,''::bytea ORDER BY k.chunk_index) FROM work_proposal_chunks k WHERE k.upload_id=u.upload_id)
		FROM work_proposal_uploads u
		JOIN work_session_members m ON m.id=u.member_id AND m.session_id=u.session_id AND m.user_id=u.user_id AND m.epoch=u.epoch
		JOIN work_session_scopes x ON x.session_id=u.session_id AND x.generation=u.generation AND x.closed_at IS NULL
		WHERE u.upload_id=$1 AND u.user_id=$2 AND u.epoch=$3 AND u.state='uploading' AND u.expires_at>clock_timestamp()
		AND u.member_id=$4 AND m.status='active' AND m.role='proposer'`, uid, c.actor, c.epoch, c.termID).Scan(&p.digest, &p.media, &p.revision, &raw)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		return err
	}
	if p.digest != str(c.input, "digest") || fileDigest(raw) != p.digest || c.condition != sessionVersion("U", p.revision) {
		return nil
	}
	p.content, p.rejection = proposalNormalize(c.ctx, p.media, raw)
	if c.metadata == nil {
		c.metadata = M{}
	}
	c.metadata["proposal_checked"] = p
	return nil
}
