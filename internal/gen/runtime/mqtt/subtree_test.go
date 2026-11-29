package mqtt

import (
	"reflect"
	"sort"
	"testing"
)

// subtreeIDs flattens a match result to sorted "id:value" strings for comparison.
func subtreeIDs(m subMatches[string]) (subs, shared []string) {
	for _, s := range m.subs {
		subs = append(subs, s.id+":"+s.val)
	}
	for _, g := range m.shared {
		for _, s := range g.members {
			shared = append(shared, g.group+"|"+g.filter+"|"+s.id+":"+s.val)
		}
	}
	sort.Strings(subs)
	sort.Strings(shared)
	return subs, shared
}

func TestSubtree_Match(t *testing.T) {
	var st subtree[string]
	st.add("a/b", "c1", "exact")
	st.add("a/+", "c1", "plus")
	st.add("a/#", "c2", "hash")
	st.add("#", "c3", "all")
	st.add("+/b", "c4", "plusb")
	st.add("x/y", "c5", "other")
	st.add("$SYS/#", "c6", "sys")

	subs, _ := subtreeIDs(st.match("a/b"))
	want := []string{"c1:exact", "c1:plus", "c2:hash", "c3:all", "c4:plusb"}
	if !reflect.DeepEqual(subs, want) {
		t.Errorf("match(a/b) = %v, want %v", subs, want)
	}

	subs, _ = subtreeIDs(st.match("a"))
	want = []string{"c2:hash", "c3:all"}
	if !reflect.DeepEqual(subs, want) {
		t.Errorf("match(a) = %v, want %v", subs, want)
	}

	subs, _ = subtreeIDs(st.match("$SYS/load"))
	want = []string{"c6:sys"}
	if !reflect.DeepEqual(subs, want) {
		t.Errorf("match($SYS/load) = %v, want %v", subs, want)
	}
}

func TestSubtree_AddReplaceRemove(t *testing.T) {
	var st subtree[string]
	if existed := st.add("a/+", "c1", "v1"); existed {
		t.Fatal("first add reported existed")
	}
	if existed := st.add("a/+", "c1", "v2"); !existed {
		t.Fatal("second add did not report existed")
	}
	subs, _ := subtreeIDs(st.match("a/x"))
	if want := []string{"c1:v2"}; !reflect.DeepEqual(subs, want) {
		t.Fatalf("after replace = %v, want %v", subs, want)
	}
	if st.remove("a/+", "c2") {
		t.Fatal("remove of unknown subscriber reported existed")
	}
	if st.remove("a/b", "c1") {
		t.Fatal("remove of unknown filter reported existed")
	}
	if !st.remove("a/+", "c1") {
		t.Fatal("remove reported not existed")
	}
	if subs, _ := subtreeIDs(st.match("a/x")); len(subs) != 0 {
		t.Fatalf("after remove = %v, want none", subs)
	}
	if len(st.root.children) != 0 {
		t.Fatalf("empty nodes not pruned: %v", st.root.children)
	}
}

func TestSubtree_Shared(t *testing.T) {
	var st subtree[string]
	st.add("$share/g/a/+", "c2", "q1")
	st.add("$share/g/a/+", "c1", "q0")
	st.add("$share/h/a/+", "c3", "q2")
	st.add("$share/g/a/#", "c4", "q2") // same name, different filter: separate group
	st.add("a/+", "c1", "plain")
	st.add("$share/g/#", "c5", "q0")

	subs, shared := subtreeIDs(st.match("a/x"))
	if want := []string{"c1:plain"}; !reflect.DeepEqual(subs, want) {
		t.Errorf("non-shared = %v, want %v", subs, want)
	}
	want := []string{
		"g|#|c5:q0",
		"g|a/#|c4:q2",
		"g|a/+|c1:q0",
		"g|a/+|c2:q1",
		"h|a/+|c3:q2",
	}
	if !reflect.DeepEqual(shared, want) {
		t.Errorf("shared = %v, want %v", shared, want)
	}

	// Members come back sorted by subscriber ID.
	for _, g := range st.match("a/x").shared {
		if g.group == "g" && g.filter == "a/+" {
			if g.members[0].id != "c1" || g.members[1].id != "c2" {
				t.Errorf("members not sorted: %+v", g.members)
			}
		}
	}

	// A group on a node created earlier for a deeper filter reports its own filter.
	st.add("$share/g/a", "c7", "q0")
	if _, shared := subtreeIDs(st.match("a")); !reflect.DeepEqual(shared, []string{"g|#|c5:q0", "g|a/#|c4:q2", "g|a|c7:q0"}) {
		t.Errorf("match(a) shared = %v", shared)
	}
	st.remove("$share/g/a", "c7")

	// $ rule applies to the filter inside $share.
	if _, shared := subtreeIDs(st.match("$SYS/x")); len(shared) != 0 {
		t.Errorf("$share/g/# matched $SYS/x: %v", shared)
	}

	if !st.remove("$share/g/a/+", "c1") {
		t.Fatal("remove shared reported not existed")
	}
	if st.remove("$share/h/a/+", "c1") {
		t.Fatal("remove from other group reported existed")
	}
	_, shared = subtreeIDs(st.match("a/x"))
	want = []string{"g|#|c5:q0", "g|a/#|c4:q2", "g|a/+|c2:q1", "h|a/+|c3:q2"}
	if !reflect.DeepEqual(shared, want) {
		t.Errorf("after remove shared = %v, want %v", shared, want)
	}
}
