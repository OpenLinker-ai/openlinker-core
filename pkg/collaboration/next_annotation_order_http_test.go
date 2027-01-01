package collaboration_test

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNextAnnotationHTTPReturningAuthorCannotUseOldTerm(t *testing.T) {
	p := newShareProbe(t)
	first, second, comment := p.twoAnnotations("R1")
	path := p.annotationPath(second, first)
	sourcePath := p.annotationPath(first, nil)
	row := p.only("R1", path)
	cmd := p.placement("R1", row, "author", "placed", annotationRange(0, 2))
	ticket := p.signed(cmd)
	success := p.actNext(p.placement("L", p.only("L", path), "lead", "removed", nil), 200)
	require.Equal(t, float64(1), success["mapping_revision"])
	p.write(reviewWrite{"O", "comment.resolve", p.path + "/deliveries/" + first["delivery_id"].(string) + "/comments/" + comment + "/resolve", "C1", reviewJSON{"item_id": p.item, "delivery_id": first["delivery_id"], "comment_id": comment}, reviewJSON{"actor_term": p.term["O"]}}, 404)
	p.write(p.answer("R1", second, "revise before reassignment"), 200)
	old := p.term["R1"]
	p.write(reviewWrite{"R1", "term.end", p.path + "/terms/" + old + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": old}, reviewJSON{"actor_term": old, "reason_code": "leave"}}, 200)
	p.inviteFor("R1", "vacancy")
	require.NotEqual(t, old, p.term["R1"])
	p.read("R1", path, 404)
	p.read("R1", sourcePath, 404)
	require.Equal(t, 404, p.commitAt(0, cmd, ticket).status)
	p.noDisclosure(cmd, 404)
	third := p.annotatedDelivery(annotationMoved)
	p.read("R1", p.annotationPath(third, nil), 200)
	p.read("R1", p.annotationPath(third, first), 404)
	require.Equal(t, "removed", p.only("L", path)["disposition"])
	p.count(1, "SELECT count(*) FROM work_review_mappings WHERE item_id=$1 AND mapping_revision=1", p.item)
	p.count(1, "SELECT count(*) FROM work_comments WHERE id=$1 AND version=1 AND NOT resolved", comment)
}

func TestNextAnnotationHTTPBothFirstPlacements(t *testing.T) {
	for _, authorFirst := range []bool{false, true} {
		t.Run(map[bool]string{true: "author", false: "lead"}[authorFirst], func(t *testing.T) {
			p := newShareProbe(t)
			first, second, _ := p.twoAnnotations("R1")
			path := p.annotationPath(second, first)
			a := p.placement("R1", p.only("R1", path), "author", "removed", nil)
			l := p.placement("L", p.only("L", path), "lead", "placed", annotationRange(1, 3))
			win, lose := l, a
			if authorFirst {
				win, lose = a, l
			}
			before, after := p.signed(win), p.signed(lose)
			require.Equal(t, float64(1), p.commit(win, before, 200)["mapping_revision"])
			p.commit(lose, after, 409)
			row := p.only("R1", path)
			require.Equal(t, win.input["disposition"], row["disposition"])
			require.Equal(t, float64(1), row["mapping_revision"])
			p.actNext(p.placement("L", p.only("L", path), "lead", "unresolved", nil), 200)
			p.actNext(win, 409)
			p.count(1, "SELECT count(*) FROM work_review_mappings WHERE item_id=$1 AND disposition='unresolved' AND mapping_revision=2 AND start_cp IS NULL AND end_cp IS NULL", p.item)
		})
	}
}
