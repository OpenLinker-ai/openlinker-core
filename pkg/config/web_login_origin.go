package config

import (
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

var webLoginNumber = regexp.MustCompile("^(0x[0-9a-f]*|[0-9]+)$")

func webLoginLabel(label string) bool {
	if len(label) == 0 || len(label) > 63 || label[0] == '-' || label[len(label)-1] == '-' {
		return false
	}
	for i := 0; i < len(label); i++ {
		b := label[i]
		if b != '-' && (b < '0' || b > '9') && (b < 'a' || b > 'z') {
			return false
		}
	}
	return true
}

func WebLoginOrigin(origin, frontendURL, extra string) string {
	site := webLoginSite(origin)
	if site == "" {
		return ""
	}
	frontendURL = strings.TrimSpace(frontendURL)
	if origin == frontendURL || site == webLoginSite(frontendURL) {
		return site
	}
	for raw := range strings.SplitSeq(extra, ",") {
		if site == webLoginSite(strings.TrimSpace(raw)) {
			return site
		}
	}
	return ""
}

func webLoginSite(raw string) string {
	if raw == "" || len(raw) > 267 || strings.ContainsAny(raw, "%#") {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Opaque != "" ||
		u.Host == "" || u.Path != "" || u.ForceQuery || u.RawQuery != "" || strings.HasSuffix(u.Host, ":") {
		return ""
	}
	host := u.Hostname()
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Is4In6() || ip.Is6() != strings.HasPrefix(u.Host, "[") || (u.Scheme == "http" && !ip.IsLoopback()) {
			return ""
		}
		host = ip.String()
		if ip.Is6() {
			host = "[" + host + "]"
		}
	} else {
		if len(host) > 253 || strings.HasPrefix(u.Host, "[") || strings.IndexFunc(host, func(r rune) bool { return r > 127 }) >= 0 {
			return ""
		}
		host = strings.ToLower(host)
		if u.Scheme == "http" && host != "localhost" {
			return ""
		}
		for label := range strings.SplitSeq(host, ".") {
			if !webLoginLabel(label) {
				return ""
			}
		}
		if webLoginNumber.MatchString(host[strings.LastIndexByte(host, '.')+1:]) {
			return ""
		}
	}
	if port := u.Port(); port != "" {
		if _, err := strconv.ParseUint(port, 10, 16); err != nil || port[0] == '0' {
			return ""
		}
		if !(u.Scheme == "https" && port == "443" || u.Scheme == "http" && port == "80") {
			host += ":" + port
		}
	}
	return u.Scheme + "://" + host
}
