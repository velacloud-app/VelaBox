package organizer

import (
	"context"
	"strings"
	"testing"

	"velabox/internal/model"
)

func TestIgnoreFailedMarksOrganizeRecordsIgnored(t *testing.T) {
	svc, st, _, _, _, _ := newRetryTestSetup(t, "copy")
	srcPath := "/downloads/failed_sample.mkv"
	if _, err := st.AddOrganizeRecord(&model.OrganizeRecord{
		SourcePath: srcPath,
		Status:     "failed",
		Message:    "parse failed",
		SourceType: "dir_sync",
	}); err != nil {
		t.Fatalf("AddOrganizeRecord: %v", err)
	}

	if err := svc.IgnoreFailed(context.Background(), IgnoreRequest{
		SourcePath: srcPath,
		SourceType: "dir_sync",
	}); err != nil {
		t.Fatalf("IgnoreFailed: %v", err)
	}

	recs, err := st.ListOrganizeRecords(10)
	if err != nil {
		t.Fatalf("ListOrganizeRecords: %v", err)
	}
	if len(recs) != 1 || recs[0].Status != "ignored" {
		t.Fatalf("expected organize record status 'ignored', got %+v", recs)
	}
}

func TestRetryFailedRejectsEducationAndUnrecognizedWithGuidance(t *testing.T) {
	svc, st, _, _, _, _ := newRetryTestSetup(t, "copy")
	srcPath := "/media/education/course01.mp4"
	if _, err := st.AddOrganizeRecord(&model.OrganizeRecord{
		SourcePath: srcPath,
		Status:     "failed",
		Message:    "move failed",
		SourceType: "education_organize",
	}); err != nil {
		t.Fatalf("AddOrganizeRecord: %v", err)
	}

	_, err := svc.RetryFailed(context.Background(), RetryRequest{
		SourcePath: srcPath,
	})
	if err == nil {
		t.Fatalf("expected guidance error when retrying education_organize record")
	}
	if !strings.Contains(err.Error(), "教育整理") {
		t.Fatalf("expected Chinese guidance error mentioning 教育整理, got %q", err.Error())
	}
}
