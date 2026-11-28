package main

import "testing"

func TestBuildReportGapCoveredByDLT(t *testing.T) {
	sink := []sinkRow{
		{UserID: "u1", Seq: 1, InsertID: 1},
		{UserID: "u1", Seq: 3, InsertID: 2},
	}
	dlt := []dltEvent{{UserID: "u1", Seq: 2}}

	rep := buildReport("login", "now", sink, 4, dlt, 0)

	if rep.LostEvents != 0 {
		t.Fatalf("lost = %d, want 0", rep.LostEvents)
	}
	if rep.PoisonedInDLT != 1 {
		t.Fatalf("poisoned = %d, want 1", rep.PoisonedInDLT)
	}
	if rep.DuplicatesDropped != 4 {
		t.Fatalf("duplicates = %d, want 4", rep.DuplicatesDropped)
	}
	if rep.Status != "OK" {
		t.Fatalf("status = %q, want OK", rep.Status)
	}
}

func TestBuildReportLostWithoutDLT(t *testing.T) {
	sink := []sinkRow{
		{UserID: "u1", Seq: 1, InsertID: 1},
		{UserID: "u1", Seq: 3, InsertID: 2},
	}

	rep := buildReport("login", "now", sink, 0, nil, 0)

	if rep.LostEvents != 1 {
		t.Fatalf("lost = %d, want 1", rep.LostEvents)
	}
	if rep.Status != "FAIL" {
		t.Fatalf("status = %q, want FAIL", rep.Status)
	}
}

func TestBuildReportOrderViolations(t *testing.T) {
	sink := []sinkRow{
		{UserID: "u1", Seq: 2, InsertID: 1},
		{UserID: "u1", Seq: 1, InsertID: 2},
		{UserID: "u1", Seq: 3, InsertID: 3},
	}

	rep := buildReport("login", "now", sink, 0, nil, 0)

	if rep.OrderViolations != 1 {
		t.Fatalf("violations = %d, want 1", rep.OrderViolations)
	}
	if rep.Status == "FAIL" {
		t.Fatalf("status = %q, want non-failing", rep.Status)
	}
}

func TestBuildReportSinkDLTOverlap(t *testing.T) {
	sink := []sinkRow{{UserID: "u1", Seq: 1, InsertID: 1}}
	dlt := []dltEvent{{UserID: "u1", Seq: 1}}

	rep := buildReport("login", "now", sink, 0, dlt, 0)

	if rep.SinkDLTOverlap != 1 {
		t.Fatalf("overlap = %d, want 1", rep.SinkDLTOverlap)
	}
	if rep.Status != "FAIL" {
		t.Fatalf("status = %q, want FAIL", rep.Status)
	}
}
