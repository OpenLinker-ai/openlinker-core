package collaboration_test

import (
	"fmt"
	"net/url"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

const annotationText = "甲\ne\u0301👩‍💻乙\n\nsecond paragraph"
const annotationMoved = "second paragraph\n \t\n甲\né👩‍💻乙"

func annotationRange(start, end int) reviewJSON {
	return reviewJSON{"field": "evidence", "criterion_id": "K7", "start": start, "end": end}
}

func (p *shareProbe) annotatedDelivery(text string) reviewJSON {
	p.t.Helper()
	w := p.preview("Review delivery", nil)
	w.input["draft"].(reviewJSON)["findings"].([]any)[0].(reviewJSON)["evidence"] = text
	return p.write(p.submit(w, p.write(w, 201)), 201)
}

func (p *shareProbe) commentAs(who string, delivery reviewJSON, reply any, c string) string {
	p.t.Helper()
	did := delivery["delivery_id"].(string)
	mention := p.term["O"]
	if who == "L" {
		mention = p.term["R1"]
	}
	input := reviewJSON{"actor_term": p.term[who], "criterion_id": "K7", "reply_to": reply, "text": "review-" + uuid.NewString(), "mentions": []any{mention}}
	return p.write(reviewWrite{who, "comment.create", p.path + "/deliveries/" + did + "/comments", c, reviewJSON{"item_id": p.item, "delivery_id": did}, input}, 201)["comment_id"].(string)
}

func (p *shareProbe) annotationPath(target, source reviewJSON) string {
	path := p.path + "/deliveries/" + target["delivery_id"].(string) + "/annotations"
	if source != nil {
		path += "?source_delivery_id=" + source["delivery_id"].(string)
	}
	return path
}

func annotationActor(row reviewJSON, action, role string) string {
	for _, raw := range row["acting"].(reviewJSON)[action].([]any) {
		mode := raw.(reviewJSON)
		if mode["role"] == role {
			return mode["acting_ref"].(string)
		}
	}
	return ""
}

func (p *shareProbe) anchorCmd(who string, row reviewJSON, selection reviewJSON) reviewWrite {
	did, comment := row["source_delivery_id"].(string), row["comment_id"].(string)
	return reviewWrite{who, "annotation.anchor", p.path + "/deliveries/" + did + "/comments/" + comment + "/anchor", row["C"].(string), reviewJSON{"item_id": p.item, "delivery_id": did, "comment_id": comment}, reviewJSON{"acting_ref": annotationActor(row, "anchor", "author"), "selection": selection}}
}

func (p *shareProbe) placement(who string, row reviewJSON, role, disposition string, selection any) reviewWrite {
	did, anchor := row["delivery_id"].(string), row["anchor_id"].(string)
	return reviewWrite{who, "annotation.place", p.path + "/deliveries/" + did + "/annotations/" + anchor, row["C"].(string), reviewJSON{"item_id": p.item, "delivery_id": did, "anchor_id": anchor}, reviewJSON{"acting_ref": annotationActor(row, "place", role), "mapping_revision": row["mapping_revision"], "selection": selection, "disposition": disposition}}
}

func (p *shareProbe) twoAnnotations(who string) (reviewJSON, reviewJSON, string) {
	p.t.Helper()
	first := p.annotatedDelivery(annotationText)
	comment := p.commentAs(who, first, nil, "C0")
	row := p.only(who, p.annotationPath(first, nil))
	require.Equal(p.t, comment, row["comment_id"])
	p.actNext(p.anchorCmd(who, row, annotationRange(2, 6)), 201)
	p.write(p.answer("R1", first, "revise evidence"), 200)
	second := p.annotatedDelivery(annotationMoved)
	return first, second, comment
}

func TestNextAnnotationHTTPRealCommentsAndDualVersionGuards(t *testing.T) {
	p := newShareProbe(t)
	first := p.annotatedDelivery(annotationText)
	comment := p.commentAs("R1", first, nil, "C0")
	path := p.annotationPath(first, nil)
	author := p.only("R1", path)
	require.Equal(t, "C1", author["C"])
	require.Equal(t, "unanchored", author["disposition"])
	require.NotEmpty(t, annotationActor(author, "anchor", "author"))
	require.Empty(t, annotationActor(p.only("O", path), "anchor", "author"))
	require.Empty(t, annotationActor(p.only("L", path), "anchor", "author"))
	p.read("outside", path, 404)
	for _, bad := range []reviewJSON{
		annotationRange(3, 4), annotationRange(4, 6), annotationRange(5, 6), annotationRange(-1, 4), annotationRange(1, 1),
		{"field": "evidence", "criterion_id": "K1", "start": 0, "end": 1}, {"field": "summary", "criterion_id": nil, "start": 0, "end": 1},
		{"field": "evidence", "criterion_id": "K7", "start": 0, "end": 1, "text": "other"},
	} {
		p.actNext(p.anchorCmd("R1", author, bad), 422)
	}
	p.noDisclosure(p.anchorCmd("L", author, annotationRange(2, 6)), 404)
	cmd := p.anchorCmd("R1", author, annotationRange(2, 6))
	invalid := reviewsCopy(t, cmd)
	invalid.condition = "C2"
	p.actNext(invalid, 409)
	a, b := p.signed(cmd), p.signed(cmd)
	anchor := p.commit(cmd, a, 201)
	require.Equal(t, anchor, p.commit(cmd, a, 200))
	p.commit(cmd, b, 409)
	p.downRejected("131_work_review_annotations")
	require.Equal(t, anchor["anchor_id"], p.only("L", path)["anchor_id"])
	p.write(p.answer("R1", first, "review notes still open"), 200)
	second := p.annotatedDelivery(annotationMoved)
	target := p.annotationPath(second, first)
	p.read("outside", target, 404)
	p.noDisclosure(p.anchorCmd("outside", author, annotationRange(2, 6)), 404)
	original := p.only("R1", target)
	lead := p.only("L", target)
	require.Equal(t, "moved", original["disposition"])
	require.Equal(t, float64(0), original["mapping_revision"])
	require.Equal(t, float64(1), original["source_revision"])
	require.Equal(t, float64(2), original["target_revision"])
	require.Equal(t, comment, original["comment_id"])
	require.Equal(t, float64(22), original["selection"].(reviewJSON)["start"])
	require.NotEmpty(t, annotationActor(original, "place", "author"))
	require.NotEmpty(t, annotationActor(lead, "place", "lead"))
	require.Empty(t, p.only("O", target)["acting"].(reviewJSON)["place"])
	p.noDisclosure(p.placement("L", original, "author", "placed", annotationRange(0, 1)), 404)
	p.actNext(p.placement("R1", original, "author", "placed", nil), 422)
	p.actNext(p.placement("R1", original, "author", "removed", annotationRange(0, 1)), 422)
	p.actNext(p.placement("R1", original, "author", "invalid", nil), 422)
	p.actNext(p.placement("R1", original, "author", "placed", annotationRange(23, 24)), 422)
	p.raceNext(p.placement("R1", original, "author", "placed", annotationRange(0, 2)), p.placement("L", lead, "lead", "removed", nil))
	current := p.only("L", target)
	require.Equal(t, float64(1), current["mapping_revision"])
	p.actNext(p.placement("L", current, "lead", "unresolved", nil), 200)
	p.actNext(p.placement("R1", original, "author", "placed", annotationRange(0, 2)), 409)
	tombstone := p.only("L", target)
	require.Equal(t, "unresolved", tombstone["disposition"])
	require.Nil(t, tombstone["selection"])
	require.Equal(t, float64(2), tombstone["mapping_revision"])
	p.count(1, "SELECT count(*) FROM work_comments WHERE id=$1 AND version=1 AND NOT resolved", comment)
	p.count(1, "SELECT count(*) FROM work_review_mappings WHERE anchor_id=$1 AND mapping_revision=2", anchor["anchor_id"])
	p.count(1, "SELECT count(*) FROM work_reviews WHERE item_id=$1 AND status='pending'", p.item)
	p.count(1, "SELECT count(*) FROM work_decisions WHERE item_id=$1", p.item)
	p.write(p.answer("R1", second, ""), 200)
	require.Empty(t, p.only("L", target)["acting"].(reviewJSON)["place"])
	p.noDisclosure(p.placement("L", tombstone, "lead", "removed", nil), 404, 409)
	p.exec("UPDATE work_items SET body_until=clock_timestamp() WHERE id=$1", p.item)
	p.read("L", target, 410)
	p.sweep()
	p.count(0, "SELECT count(*) FROM work_review_anchors WHERE item_id=$1", p.item)
	p.count(0, "SELECT count(*) FROM work_review_mappings WHERE item_id=$1", p.item)
}

func TestNextAnnotationHTTPRevisionsAreIndependent(t *testing.T) {
	p := newShareProbe(t)
	first, second, comment := p.twoAnnotations("R1")
	route := p.annotationPath(second, first)
	before := p.only("R1", route)
	p.actNext(p.placement("R1", before, "author", "placed", annotationRange(0, 3)), 200)
	cmd := p.placement("R1", p.only("R1", route), "author", "removed", nil)
	ticket := p.signed(cmd)
	p.commentAs("L", first, comment, "C1")
	p.commit(cmd, ticket, 409)
	current := p.find("R1", route, "comment_id", comment)
	require.Equal(t, "C2", current["C"])
	require.Equal(t, "unresolved", current["disposition"])
	require.Nil(t, current["selection"])
	require.Equal(t, float64(1), current["mapping_revision"])
	p.actNext(p.placement("R1", current, "author", "removed", nil), 200)
	p.write(p.answer("R1", second, "review again"), 200)
	third := p.annotatedDelivery(annotationMoved)
	directPath := p.annotationPath(third, first)
	direct := p.find("L", directPath, "comment_id", comment)
	require.Equal(t, float64(0), direct["mapping_revision"])
	require.Equal(t, "unresolved", direct["disposition"])
	p.actNext(p.placement("L", direct, "lead", "placed", annotationRange(0, 2)), 200)
	require.Equal(t, "removed", p.find("R1", route, "comment_id", comment)["disposition"])
	p.write(reviewWrite{"R1", "comment.resolve", p.path + "/deliveries/" + first["delivery_id"].(string) + "/comments/" + comment + "/resolve", "C2", reviewJSON{"item_id": p.item, "delivery_id": first["delivery_id"], "comment_id": comment}, reviewJSON{"actor_term": p.term["R1"]}}, 200)
	for _, path := range []string{route, directPath} {
		row := p.find("L", path, "comment_id", comment)
		require.Equal(t, "C3", row["C"])
		require.Equal(t, "unresolved", row["disposition"])
		require.Nil(t, row["selection"])
	}
	p.actNext(p.placement("L", p.find("L", directPath, "comment_id", comment), "lead", "removed", nil), 200)
	p.count(1, "SELECT count(*) FROM work_comments WHERE id=$1 AND resolved AND version=3", comment)
	p.count(2, "SELECT count(*) FROM work_review_mappings WHERE item_id=$1 AND mapping_revision=2", p.item)
}

func TestNextAnnotationHTTPActorsAmbiguityAndRevocation(t *testing.T) {
	p := newShareProbe(t)
	first, second, comment := p.twoAnnotations("L")
	route := p.annotationPath(second, first)
	row := p.only("L", route)
	require.Len(t, row["acting"].(reviewJSON)["place"], 2)
	require.NotEqual(t, annotationActor(row, "place", "lead"), annotationActor(row, "place", "author"))
	p.noDisclosure(p.placement("L", row, "", "placed", annotationRange(0, 1)), 404, 422)
	place := p.placement("L", row, "author", "removed", nil)
	ticket := p.signed(place)
	p.commit(place, ticket, 200)
	require.Equal(t, "removed", p.only("O", route)["disposition"])
	p.read("O", p.annotationPath(first, second), 404)
	p.read("O", p.annotationPath(second, nil)+"?source_delivery_id="+uuid.NewString(), 404)
	p.read("O", route+"&source_delivery_id="+first["delivery_id"].(string), 400)
	p.read("O", route+"&author=me", 400)
	p.write(p.answer("R1", second, "another pass"), 200)
	original := p.term["R1"]
	p.count(1, "SELECT count(*) FROM work_comment_mentions WHERE comment_id=$1 AND term_id=$2", comment, original)
	p.write(reviewWrite{"R1", "term.end", p.path + "/terms/" + original + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": original}, reviewJSON{"actor_term": original, "reason_code": "leave"}}, 200)
	p.inviteFor("R1", "vacancy")
	require.NotEqual(t, original, p.term["R1"])
	third := p.annotatedDelivery(annotationMoved)
	fresh := p.only("L", p.annotationPath(third, first))
	require.Equal(t, "moved", fresh["disposition"])
	require.Equal(t, float64(0), fresh["mapping_revision"])
	require.Equal(t, comment, fresh["comment_id"])
	p.count(0, "SELECT count(*) FROM work_comment_mentions WHERE comment_id=$1 AND term_id IN ($2,$3)", comment, original, p.term["R1"])
	p.read("R1", route, 404)
	p.read("R1", p.annotationPath(third, first), 404)
	p.read("R1", p.annotationPath(third, nil), 200)
	p.write(reviewWrite{"L", "term.end", p.path + "/terms/" + p.term["L"] + "/end", "T1", reviewJSON{"item_id": p.item, "term_id": p.term["L"]}, reviewJSON{"actor_term": p.term["L"], "reason_code": "leave"}}, 200)
	p.read("L", route, 404)
	p.noDisclosure(p.placement("L", fresh, "author", "removed", nil), 404)
	require.Equal(t, 404, p.commitAt(1, place, ticket).status)
	p.count(1, "SELECT count(*) FROM work_review_mappings WHERE item_id=$1", p.item)
}

func TestNextAnnotationHTTPContextAndCrossVersionCases(t *testing.T) {
	for _, tc := range []struct{ name, text, want string }{
		{"duplicated", "甲\né👩‍💻乙\n\n甲\né👩‍💻乙", "unresolved"},
		{"split", "甲\n\né👩‍💻乙", "unresolved"},
		{"merged", "甲\né👩‍💻乙\nsecond paragraph", "unresolved"},
		{"changed", "甲\né👩‍💻!", "unresolved"},
		{"deleted", "second paragraph", "unresolved"},
		{"unchanged_without_stable_id", annotationText, "moved"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newShareProbe(t)
			first := p.annotatedDelivery(annotationText)
			p.commentAs("R1", first, nil, "C0")
			row := p.only("R1", p.annotationPath(first, nil))
			p.actNext(p.anchorCmd("R1", row, annotationRange(2, 6)), 201)
			p.write(p.answer("R1", first, "changes"), 200)
			second := p.annotatedDelivery(tc.text)
			result := p.only("R1", p.annotationPath(second, first))
			require.Equal(t, tc.want, result["disposition"])
			if tc.want == "unresolved" {
				require.Nil(t, result["selection"])
			}
		})
	}
}

func TestNextAnnotationHTTPConcurrentMappingRevision(t *testing.T) {
	shareRaceBatches(t, 25, annotationMappingRace)
}

func annotationMappingRace(t *testing.T, loops int) {
	p := newShareProbe(t)
	first, second, _ := p.twoAnnotations("R1")
	route := p.annotationPath(second, first)
	for n := 0; n < loops; n++ {
		a, l := p.only("R1", route), p.only("L", route)
		require.Equal(t, float64(n), a["mapping_revision"])
		require.Equal(t, a["mapping_revision"], l["mapping_revision"])
		p.raceNext(p.placement("R1", a, "author", "removed", nil), p.placement("L", l, "lead", "placed", annotationRange(1, 2)))
	}
	p.count(1, "SELECT count(*) FROM work_review_mappings WHERE item_id=$1 AND mapping_revision=$2", p.item, loops)
	t.Logf("concurrent placements: %d two-instance rounds, %d revisions", loops, loops)
}

func TestNextAnnotationHTTPRealCursorAndDatabaseConstraints(t *testing.T) {
	p := newShareProbe(t)
	for _, table := range []string{"work_review_anchors", "work_review_mappings"} {
		require.True(t, p.installed(table), table)
	}
	first := p.annotatedDelivery(annotationText)
	p.commentAs("R1", first, nil, "C0")
	p.commentAs("R1", first, nil, "C0")
	route := p.annotationPath(first, nil)
	page := p.read("R1", route+"?limit=1", 200)
	require.Len(t, page["items"], 1)
	cursor := url.QueryEscape(page["next_cursor"].(string))
	require.Len(t, p.rows("R1", route+"?limit=1&cursor="+cursor), 1)
	p.read("L", route+"?limit=1&cursor="+cursor, 404)
	p.actNext(p.anchorCmd("R1", page["items"].([]any)[0].(reviewJSON), annotationRange(2, 6)), 201)
	p.write(p.answer("R1", first, "changes"), 200)
	second := p.annotatedDelivery(annotationMoved)
	row := p.only("L", p.annotationPath(second, first))
	p.actNext(p.placement("L", row, "lead", "placed", annotationRange(0, 3)), 200)
	for _, q := range []string{
		"UPDATE work_review_anchors SET source_revision=2 WHERE item_id=$1",
		"UPDATE work_review_anchors SET start_cp=0 WHERE item_id=$1",
		"UPDATE work_review_mappings SET mapping_revision=0 WHERE item_id=$1",
		"UPDATE work_review_mappings SET mapping_revision=mapping_revision+2 WHERE item_id=$1",
		"UPDATE work_review_mappings SET acting_term=gen_random_uuid() WHERE item_id=$1",
	} {
		_, err := p.pool.Exec(t.Context(), q, p.item)
		require.Error(t, err, fmt.Sprint("expected rejection for ", q))
	}
}
