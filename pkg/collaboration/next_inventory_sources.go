package collaboration

import "strings"

type nextInventorySource struct {
	name   string
	tables []string
	facts  string
}

var nextInventorySources = map[int64]nextInventorySource{}

func nextRegisterInventory(version int64, name, tables, facts string) {
	if version < 119 || name == "" || len(strings.Fields(tables)) == 0 || strings.TrimSpace(facts) == "" || nextInventorySources[version].name != "" {
		panic("invalid governance inventory source")
	}
	nextInventorySources[version] = nextInventorySource{name, strings.Fields(tables), facts}
}

func (source nextInventorySource) aggregate() string {
	return `WITH sampled AS (SELECT $1::timestamptz AS observed_at),
	facts(domain,state,since,blocking,missing,delta,unsafe) AS (` + source.facts + `)
	SELECT domain,state,count(*),min(since) FILTER (WHERE blocking OR missing OR delta<>0),
	 count(*) FILTER(WHERE blocking OR missing OR delta<>0),
	 count(*) FILTER(WHERE missing OR delta<>0),
	 COALESCE(sum(abs(delta::numeric)),0)::bigint,
	 count(*) FILTER(WHERE unsafe OR missing OR delta<>0),
	 bool_or(domain IS NULL OR state IS NULL OR since IS NULL OR NOT isfinite(since)
	       OR blocking IS NULL OR missing IS NULL OR delta IS NULL OR unsafe IS NULL)
	 FROM facts GROUP BY domain,state`
}
