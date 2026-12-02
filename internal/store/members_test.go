package store_test

import (
	"errors"
	"testing"
	"time"

	"github.com/reliant-labs/ranger/internal/store"
)

func member(id, inc, addr string, state store.TaskState) store.Member {
	return store.Member{TaskID: id, Incarnation: inc, Address: addr, Zone: "z1", State: state}
}

func TestSyncMembers(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", time.Minute)

	res, err := h.st.SyncMembers(h.ctx, lease, []store.Member{
		member("pod-a", "uid-a", "10.0.0.1:80", store.TaskStateActive),
		member("pod-b", "uid-b", "10.0.0.2:80", store.TaskStateActive),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Changed || res.Joined != 2 {
		t.Fatalf("first sync = %+v, want two joins", res)
	}
	tasks, err := h.st.ListTasks(h.ctx, job)
	if err != nil {
		t.Fatal(err)
	}
	if len(tasks) != 2 || tasks[0].TaskID != "pod-a" || tasks[0].Capacity != 1 || tasks[0].Zone != "z1" || tasks[0].HeartbeatAge > time.Second {
		t.Fatalf("rows = %+v", tasks)
	}
	// A Rangelet in pod-a reports what it applied; a refresh keeps it.
	if found, err := h.st.RecordMemberReport(h.ctx, job, "pod-a", 4, load(4, 0, 100, 2)); err != nil || !found {
		t.Fatalf("member report = %v, %v", found, err)
	}
	seqA, registeredA := tasks[0].IncarnationSeq, tasks[0].RegisteredAt

	res, err = h.st.SyncMembers(h.ctx, lease, []store.Member{
		member("pod-a", "uid-a", "10.0.0.1:80", store.TaskStateActive),
		member("pod-b", "uid-b", "10.0.0.2:80", store.TaskStateActive),
	})
	if err != nil || res.Changed {
		t.Fatalf("refresh = %+v, %v; want unchanged", res, err)
	}
	tasks, _ = h.st.ListTasks(h.ctx, job)
	if tasks[0].AppliedGeneration != 4 || tasks[0].IncarnationSeq != seqA || !tasks[0].RegisteredAt.Equal(registeredA) {
		t.Fatalf("refresh rewrote the row: %+v", tasks[0])
	}

	// pod-a recreated (new UID), pod-b terminating, pod-c new.
	res, err = h.st.SyncMembers(h.ctx, lease, []store.Member{
		member("pod-a", "uid-a2", "10.0.0.7:80", store.TaskStateActive),
		member("pod-b", "uid-b", "10.0.0.2:80", store.TaskStateDraining),
		member("pod-c", "uid-c", "10.0.0.3:80", store.TaskStateActive),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !res.Changed || res.Joined != 1 || res.Updated != 2 || res.Left != 0 {
		t.Fatalf("change = %+v", res)
	}
	tasks, _ = h.st.ListTasks(h.ctx, job)
	if a := tasks[0]; a.Incarnation != "uid-a2" || a.Address != "10.0.0.7:80" || a.AppliedGeneration != 0 || a.IncarnationSeq == seqA {
		t.Fatalf("recreated pod row = %+v, want a fresh incarnation", a)
	}
	if tasks[1].State != store.TaskStateDraining {
		t.Fatalf("pod-b = %+v, want DRAINING", tasks[1])
	}

	// pod-b is gone: its row and load reports go.
	if _, err := h.st.RecordMemberReport(h.ctx, job, "pod-b", 0, load(1, 0, 100, 1)); err != nil {
		t.Fatal(err)
	}
	res, err = h.st.SyncMembers(h.ctx, lease, []store.Member{
		member("pod-a", "uid-a2", "10.0.0.7:80", store.TaskStateActive),
		member("pod-c", "uid-c", "10.0.0.3:80", store.TaskStateActive),
	})
	if err != nil || res.Left != 1 {
		t.Fatalf("removal = %+v, %v", res, err)
	}
	reports, err := h.st.ListLoadReports(h.ctx, job, 0)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range reports {
		if r.TaskID == "pod-b" {
			t.Fatal("a removed member's load reports survived")
		}
	}

	// An empty membership empties the rows (the assigner, not the store,
	// refuses to publish an empty assignment).
	if res, err = h.st.SyncMembers(h.ctx, lease, nil); err != nil || res.Left != 2 {
		t.Fatalf("empty sync = %+v, %v", res, err)
	}
	if tasks, _ = h.st.ListTasks(h.ctx, job); len(tasks) != 0 {
		t.Fatalf("rows after an empty sync = %+v", tasks)
	}
}

func TestSyncMembersIsFenced(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	old := mustAcquire(t, h, job, "old", time.Minute)
	h.expireLease(t, job)
	mustAcquire(t, h, job, "new", time.Minute)
	_, err := h.st.SyncMembers(h.ctx, old, []store.Member{member("pod-a", "uid-a", "10.0.0.1:80", store.TaskStateActive)})
	if !errors.Is(err, store.ErrFenced) {
		t.Fatalf("deposed leader's sync = %v, want ErrFenced", err)
	}
	if tasks, _ := h.st.ListTasks(h.ctx, job); len(tasks) != 0 {
		t.Fatalf("a fenced sync wrote rows: %+v", tasks)
	}
}

func TestSyncMembersRefusesMalformedInput(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	lease := mustAcquire(t, h, job, "leader", time.Minute)
	for name, ms := range map[string][]store.Member{
		"duplicate":      {member("a", "1", "x:1", store.TaskStateActive), member("a", "2", "x:2", store.TaskStateActive)},
		"no incarnation": {member("a", "", "x:1", store.TaskStateActive)},
		"bad state":      {member("a", "1", "x:1", "GONE")},
	} {
		if _, err := h.st.SyncMembers(h.ctx, lease, ms); !errors.Is(err, store.ErrInvalid) {
			t.Errorf("%s: %v, want ErrInvalid", name, err)
		}
	}
}

func TestRecordMemberReportNeverAddsMembers(t *testing.T) {
	h := newHarness(t)
	job := h.seedJob(t, "", "kv", "")
	found, err := h.st.RecordMemberReport(h.ctx, job, "stranger", 3, load(3, 0, 100, 1))
	if err != nil || found {
		t.Fatalf("report from a non-member = %v, %v; want not found", found, err)
	}
	if tasks, _ := h.st.ListTasks(h.ctx, job); len(tasks) != 0 {
		t.Fatalf("a member report inserted a row: %+v", tasks)
	}
}
