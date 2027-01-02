package config

import (
	"strings"
	"testing"
)

func TestWebLoginOrigin(t *testing.T) {
	const first = "https://hosted.example.test"
	const second = "https://core.example.test:8443"
	for _, tc := range []struct {
		origin, frontend, extra, want string
	}{
		{first, first, "", first},
		{first, "  HTTPS://HoStEd.EXAMPLE.test:443  ", "", first},
		{"HTTPS://Hosted.example.test:443", first, "", first},
		{second, first, "https://other.test, " + second + ", " + first, second},
		{second, "", second, second},
		{"http://LOCALHOST:3001", first, "http://localhost:3001", "http://localhost:3001"},
		{"http://127.0.0.1:80", "http://127.0.0.1", "", "http://127.0.0.1"},
		{"http://[0:0:0:0:0:0:0:1]:3001", first, "http://[::1]:3001", "http://[::1]:3001"},
		{"https://[2001:db8::5]:65535", "https://[2001:db8::5]:65535", "", "https://[2001:db8::5]:65535"},
		{"https://xn--bcher-kva.example", "https://xn--bcher-kva.example", "", "https://xn--bcher-kva.example"},
		{first, "", "", ""},
		{first, "https://*.example.test", "*", ""},
		{first, first + ".elsewhere.test", "https://other.test", ""},
		{second, first, "https://core.example.test", ""},
		{second, first, "https://core.example.test:8443.evil.test", ""},
		{first, first + "/a", first + "#", ""},
		{first, first + "," + second, "", ""},
		{" " + first, first, "", ""},
		{first + " ", first, "", ""},
		{"http://localhost", "https://localhost", "", ""},
	} {
		if got := WebLoginOrigin(tc.origin, tc.frontend, tc.extra); got != tc.want {
			t.Errorf("origin %q primary %q additional %q = %q, want %q", tc.origin, tc.frontend, tc.extra, got, tc.want)
		}
	}
}

func TestWebLoginOriginRejectsNonOriginsEvenIfConfigured(t *testing.T) {
	const site = "https://core.example.test"
	for _, value := range []string{
		"", "*", "null", "https://*", "https://*.example.test", site + "/", site + "/path", site + "/..",
		site + "?", site + "?a", site + "#", site + "#fragment", site + ":", site + ":0", site + ":01",
		site + ":0443", site + ":65536", site + ":+443", site + ":443:443", site + ":abc",
		site + "\t", site + "\n", site + " " + site, site + "," + site, "https://a,b", site + ".",
		"https://@core.example.test", "https://user:pw@core.example.test", "https://core%2eexample.test",
		"//core.example.test", "https:core.example.test", "https://", "https://:443", "https://[bad]",
		"https://-app.test", "https://app-.test", "https://app..test", "https://" + strings.Repeat("a", 64) + ".test",
		"https://[127.0.0.1]", "https://::1", "https://[fe80::1%25en0]", "https://127.1", "https://0177.0.0.1",
		"https://0x7f000001", "https://2130706433", "https://999.999.999.999", "https://[::ffff:127.0.0.1]",
		"http://core.example.test", "http://localhost.example.test", "http://127.evil", "http://192.168.1.1",
		"http://[::]", "http://[fe80::1]", "http://localhost.", "ftp://localhost", "file://localhost",
	} {
		if WebLoginOrigin(value, value, "") != "" || WebLoginOrigin(value, "", value) != "" {
			t.Errorf("configured non-origin accepted %q", value)
		}
	}
}
