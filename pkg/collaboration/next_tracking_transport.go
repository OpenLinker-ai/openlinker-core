package collaboration

import (
	"crypto/sha256"
	"io"
	"net/http"
	"strings"
	"time"
)

func checkGitHTTP(req *http.Request) (checkGitReply, error) {
	scope, _ := req.Context().Value(checkGitScopeKey{}).(*checkGitReadScope)
	if scope == nil || req.Method != http.MethodGet {
		return checkGitFetch(req, nil, "")
	}
	dst := req.URL.String()
	if !strings.HasPrefix(dst, scope.base+"/") {
		return checkGitReply{}, &checkRemoteError{}
	}
	key := checkGitReadKey{route: strings.TrimPrefix(dst, scope.base), provider: scope.provider, url: dst, credential: sha256.Sum256([]byte(req.Header.Get("Authorization")))}
	flight, lead := scope.group.arrive(key)
	if !lead {
		select {
		case <-req.Context().Done():
			return checkGitReply{}, &checkRemoteError{}
		case <-flight.ready:
			return flight.reply, flight.err
		}
	}
	permit, err := scope.reserve(req.Context())
	if flight != nil {
		scope.group.dispatch(key)
		defer close(flight.ready)
	}
	var reply checkGitReply
	if err == nil {
		reply, err = checkGitFetch(req, scope, permit)
	}
	if flight != nil {
		flight.reply, flight.err = reply, err
	}
	return reply, err
}

func checkGitTag(h http.Header) string {
	if len(h.Values("ETag")) != 1 {
		return ""
	}
	tag := h.Get("ETag")
	val := strings.TrimPrefix(tag, "W/")
	if len(val) < 2 || len(val) > 512 || val[0] != '"' || val[len(val)-1] != '"' {
		return ""
	}
	for _, b := range val[1 : len(val)-1] {
		if b < 33 || b > 126 || b == '"' {
			return ""
		}
	}
	return tag
}

func checkGitFetch(req *http.Request, s *checkGitReadScope, permit string) (checkGitReply, error) {
	const maximum = 8 << 20
	var prior checkGitReply
	endpoint := req.URL.String()
	if s != nil {
		prior = s.cache[endpoint]
		if tag := checkGitTag(prior.header); tag != "" {
			req.Header.Set("If-None-Match", tag)
		}
	}
	client := &http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	response, err := client.Do(req)
	if err != nil {
		return checkGitReply{}, &checkRemoteError{}
	}
	defer response.Body.Close()
	if s != nil {
		if err = s.charge(req.Context(), permit, response); err != nil {
			return checkGitReply{}, &checkRemoteError{}
		}
	}
	if response.StatusCode == http.StatusNotModified {
		sent := req.Header.Get("If-None-Match")
		if sent == "" || response.Header.Get("ETag") != "" && checkGitTag(response.Header) != sent ||
			len(response.Header.Values("Link")) > 0 && strings.Join(response.Header.Values("Link"), ",") != strings.Join(prior.header.Values("Link"), ",") {
			return checkGitReply{}, &checkRemoteError{}
		}
		return prior, nil
	}
	if response.StatusCode < 200 || response.StatusCode > 299 {
		return checkGitReply{}, checkHTTPFailure(response)
	}
	if s != nil && response.StatusCode != http.StatusOK {
		return checkGitReply{}, &checkRemoteError{}
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, maximum+1))
	if err != nil || len(raw) > maximum {
		return checkGitReply{}, &checkRemoteError{}
	}
	reply := checkGitReply{body: raw, header: response.Header}
	if s != nil {
		if prior.body != nil {
			delete(s.cache, endpoint)
			s.size -= len(prior.body)
		}
		if s.size+len(raw) <= maximum && len(s.cache) < 256 && checkGitTag(response.Header) != "" &&
			!strings.Contains(strings.ToLower(strings.Join(response.Header.Values("Cache-Control"), ",")), "no-store") && response.Header.Get("Vary") != "*" {
			if s.cache == nil {
				s.cache = make(map[string]checkGitReply)
			}
			s.cache[endpoint] = reply
			s.size += len(raw)
		}
	}
	return reply, nil
}
