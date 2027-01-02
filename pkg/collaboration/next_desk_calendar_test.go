package collaboration

import (
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNextDeskPeriodsFollowReaderZone(t *testing.T) {
	for _, tc := range []struct {
		name, zone, due, now, deadline string
		want                           bool
	}{
		{"shanghai same evening", "Asia/Shanghai", "today", "2027-01-05T07:00:00+08:00", "2027-01-05T18:00:00+08:00", true},
		{"shanghai start of day", "Asia/Shanghai", "today", "2027-01-05T07:00:00+08:00", "2027-01-05T00:00:00+08:00", true},
		{"shanghai previous evening", "Asia/Shanghai", "today", "2027-01-05T07:00:00+08:00", "2027-01-04T23:59:59+08:00", false},
		{"shanghai next midnight", "Asia/Shanghai", "today", "2027-01-05T10:00:00+08:00", "2027-01-06T00:00:00+08:00", false},
		{"new york same night", "America/New_York", "today", "2027-01-05T10:00:00-05:00", "2027-01-05T21:00:00-05:00", true},
		{"new york late evening", "America/New_York", "today", "2027-01-05T20:00:00-05:00", "2027-01-05T21:00:00-05:00", true},
		{"short day end", "America/New_York", "today", "2027-03-14T12:00:00-04:00", "2027-03-14T23:30:00-04:00", true},
		{"after short day", "America/New_York", "today", "2027-03-14T12:00:00-04:00", "2027-03-15T00:00:00-04:00", false},
		{"long day end", "America/New_York", "today", "2027-11-07T12:00:00-05:00", "2027-11-07T23:30:00-05:00", true},
		{"week last day", "Asia/Shanghai", "week", "2027-01-05T07:00:00+08:00", "2027-01-11T23:59:59+08:00", true},
		{"after week", "Asia/Shanghai", "week", "2027-01-05T07:00:00+08:00", "2027-01-12T00:00:00+08:00", false},
		{"no zone stays UTC", "", "today", "2027-01-05T07:00:00+08:00", "2027-01-05T18:00:00+08:00", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now, err := time.Parse(time.RFC3339, tc.now)
			require.NoError(t, err)
			deadline, err := time.Parse(time.RFC3339, tc.deadline)
			require.NoError(t, err)
			row := &deskRow{}
			row.Due = deadline.UTC()
			require.Equal(t, tc.want, deskFilter{Due: tc.due, Zone: tc.zone}.matches(row, now.UTC()))
		})
	}
}

func TestNextDeskZoneFilter(t *testing.T) {
	read := func(query string) (deskFilter, error) {
		values, err := url.ParseQuery(query)
		require.NoError(t, err)
		return deskFilterFor(&command{query: values}, "desk")
	}
	f, err := read("due=today&zone=Asia%2FShanghai")
	require.NoError(t, err)
	require.Equal(t, "Asia/Shanghai", f.Zone)
	for _, zone := range []string{"Local", "Nowhere%2FCity", "..%2F..%2Fetc%2Fpasswd", "", "%2BUTC"} {
		_, err = read("due=today&zone=" + zone)
		require.Error(t, err, zone)
	}
	_, err = read("due=today&zone=UTC&zone=UTC")
	require.Error(t, err)
}
