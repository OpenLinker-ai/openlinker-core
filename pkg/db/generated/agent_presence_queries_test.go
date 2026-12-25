package db

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

func sessionPredicateLines(t *testing.T, statement, from, to string) []string {
	t.Helper()
	start := strings.Index(statement, from)
	if start < 0 {
		t.Fatalf("statement has no %q", from)
	}
	end := strings.Index(statement[start:], to)
	if end < 0 {
		t.Fatalf("statement has no %q after %q", to, from)
	}
	return strings.Fields(statement[start : start+end])
}

func TestConnectionSummaryUsesTheExistingOnlineRule(t *testing.T) {
	existing := sessionPredicateLines(t, hasActiveRuntimeSessionForAgent, "AND s.status IN ('active', 'draining')", "\n)")
	summary := sessionPredicateLines(t, listAgentConnectionSummaries, "AND s.status IN ('active', 'draining')", "\n)\nSELECT requested.agent_id")
	if strings.Join(existing, " ") != strings.Join(summary, " ") {
		t.Fatalf("the connection summary must count exactly the Sessions HasActiveRuntimeSessionForAgent counts\nexisting: %s\nsummary:  %s",
			strings.Join(existing, " "), strings.Join(summary, " "))
	}
	for _, join := range []string{
		"JOIN runtime_nodes n ON n.node_id = s.node_id",
		"JOIN agent_tokens t ON t.id = s.credential_id AND t.agent_id = s.agent_id",
		"AND wire.support_tier IN ('current', 'previous')",
	} {
		if !strings.Contains(hasActiveRuntimeSessionForAgent, join) || !strings.Contains(listAgentConnectionSummaries, join) {
			t.Fatalf("both statements must join with %q", join)
		}
	}
	free := strings.Join(strings.Fields(getRuntimeClaimSlotsFree), " ")
	for _, condition := range []string{"s.status = 'active'", "s.inflight < s.capacity", "n.status = 'active'", "n.inflight < n.capacity"} {
		if !strings.Contains(free, condition) || !strings.Contains(listAgentConnectionSummaries, condition) {
			t.Fatalf("the free-slot rule must contain %q in both statements", condition)
		}
	}
}

func TestPresenceTablesAreAlwaysReadWithExplicitColumns(t *testing.T) {
	tables := regexp.MustCompile(`\b(notifications|agent_owner_settings)\b`)
	star := regexp.MustCompile(`(?i)(SELECT|RETURNING)\s+(\w+\.)?\*|\b\w+\.\*`)
	statement := regexp.MustCompile("(?s)`[^`]*`")
	roots := []string{filepath.Join("..", ".."), filepath.Join("..", "..", "..", "cmd")}
	checked := 0
	for _, root := range roots {
		err := filepath.WalkDir(root, func(path string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				return nil
			}
			isGo := strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go")
			isSQL := strings.HasSuffix(path, ".sql") && strings.Contains(path, filepath.Join("db", "queries"))
			if !isGo && !isSQL {
				return nil
			}
			raw, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			var statements []string
			if isSQL {
				statements = strings.Split(string(raw), "-- name:")
			} else {
				statements = statement.FindAllString(string(raw), -1)
			}
			for _, sql := range statements {
				if !tables.MatchString(sql) {
					continue
				}
				checked++
				if star.MatchString(sql) {
					t.Errorf("%s reads a presence table without an explicit column list:\n%s", path, sql)
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if checked < 10 {
		t.Fatalf("only %d statements reference the presence tables; the scan is not looking at the right files", checked)
	}
}
