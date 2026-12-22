package tree

import "testing"

func TestRollup(t *testing.T) {
	now := int64(100)
	end := int64(50)

	t.Run("all done", func(t *testing.T) {
		got := Rollup([]Child{{StatusDone, 100}, {StatusDone, 100}}, nil, now)
		if got.Status != StatusDone || got.Progress != 100 || got.EndTs == nil || *got.EndTs != now {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("error and done", func(t *testing.T) {
		got := Rollup([]Child{{StatusError, 40}, {StatusDone, 100}}, &end, now)
		if got.Status != StatusError || got.Progress != 70 || got.EndTs == nil || *got.EndTs != end {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("error while sibling still runs", func(t *testing.T) {
		got := Rollup([]Child{{StatusError, 40}, {StatusInProgress, 10}}, nil, now)
		if got.Status != StatusInProgress || got.EndTs != nil {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("in progress and done", func(t *testing.T) {
		got := Rollup([]Child{{StatusInProgress, 10}, {StatusDone, 100}}, &end, now)
		if got.Status != StatusInProgress || got.Progress != 55 || got.EndTs != nil {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("only errors", func(t *testing.T) {
		got := Rollup([]Child{{StatusError, 20}, {StatusError, 40}}, nil, now)
		if got.Status != StatusError || got.Progress != 30 || got.Counters.Error != 2 {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("auto done child finishes parent as auto done", func(t *testing.T) {
		got := Rollup([]Child{{StatusDone, 100}, {StatusAutoDone, 40}}, nil, now)
		if got.Status != StatusAutoDone || got.Progress != 70 || got.EndTs == nil || *got.EndTs != now {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("auto done while sibling still runs", func(t *testing.T) {
		got := Rollup([]Child{{StatusAutoDone, 40}, {StatusInProgress, 10}}, nil, now)
		if got.Status != StatusInProgress || got.EndTs != nil {
			t.Fatalf("%+v", got)
		}
	})

	t.Run("three levels average", func(t *testing.T) {
		mid := Rollup([]Child{{StatusInProgress, 50}, {StatusPending, 0}}, nil, now)
		root := Rollup([]Child{{StatusDone, 100}, {mid.Status, mid.Progress}}, nil, now)
		if mid.Progress != 25 || root.Progress != 62.5 || root.Status != StatusInProgress {
			t.Fatalf("mid=%+v root=%+v", mid, root)
		}
	})
}

func TestLeafProgress(t *testing.T) {
	if LeafProgress(StatusDone, 3) != 100 {
		t.Fatal("done")
	}
	if LeafProgress(StatusError, 3) != 3 {
		t.Fatal("error")
	}
}
