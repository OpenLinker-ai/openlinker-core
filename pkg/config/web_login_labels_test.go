package config

import (
	"regexp"
	"strings"
	"testing"
)

func TestWebLoginOriginLabels(t *testing.T) {
	label := regexp.MustCompile("^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")
	number := regexp.MustCompile("^(0x[0-9a-f]*|[0-9]+)$")
	for _, n := range []int{0, 1, 2, 3, 62, 63, 64, 65} {
		cases := []string{strings.Repeat("a", n), strings.Repeat("3", n), strings.Repeat("-", n)}
		if n > 0 {
			for _, part := range []string{"0", "A", "z", "-", "_", "!", "~", "你", " ", "\x00", "\n", "\x7f"} {
				for _, i := range []int{0, n / 2, n - 1} {
					cases = append(cases, strings.Repeat("b", i)+part+strings.Repeat("9", n-i-1))
				}
			}
		}
		cases = append(cases, "0x", "0X00", "0xdeadbeef", "0xg", "0123", "1-2", "3-", "-a", "1a")
		for _, value := range cases {
			lower := strings.ToLower(value)
			for _, host := range []string{"edge." + value, value + ".test"} {
				origin := "https://" + host
				want := ""
				if label.MatchString(lower) && (!strings.HasPrefix(host, "edge.") || !number.MatchString(lower)) {
					want = strings.ToLower(origin)
				}
				for _, site := range []string{origin, "  " + origin + "  ", "https://other.example"} {
					if got := WebLoginOrigin(origin, site, origin); got != want {
						t.Fatalf("label %q got %q want %q", value, got, want)
					}
				}
			}
		}
	}
}

func BenchmarkWebLoginOrigin(b *testing.B) {
	const origin = "https://hosted.example.test"
	b.ReportAllocs()
	for b.Loop() {
		if WebLoginOrigin(origin, origin, "") != origin {
			b.Fatal("login origin mismatch")
		}
	}
}
