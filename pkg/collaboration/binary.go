package collaboration

import (
	"bytes"
	"net/http"

	"github.com/OpenLinker-ai/openlinker-core/pkg/attachment"
	"github.com/labstack/echo/v4"
)

type bufferedDownload struct {
	body   bytes.Buffer
	header http.Header
	status int
}

func (b *bufferedDownload) Header() http.Header    { return b.header }
func (b *bufferedDownload) WriteHeader(status int) { b.status = status }
func (b *bufferedDownload) Write(data []byte) (int, error) {
	if len(data) > attachment.MaxFileBytes-b.body.Len() {
		return 0, fail(413, "too_large")
	}
	return b.body.Write(data)
}
func (e binaryEndpoint) run(c *command) (M, error) {
	original := c.http.Response()
	buf := &bufferedDownload{header: original.Header().Clone(), status: http.StatusOK}
	c.http.SetResponse(echo.NewResponse(buf, c.http.Echo()))
	defer c.http.SetResponse(original)
	if err := e.handle(c); err != nil {
		return nil, err
	}
	c.afterCommit(func() {
		for k, values := range buf.header {
			original.Header()[k] = values
		}
		original.WriteHeader(buf.status)
		_, _ = original.Write(buf.body.Bytes())
	})
	return nil, nil
}
