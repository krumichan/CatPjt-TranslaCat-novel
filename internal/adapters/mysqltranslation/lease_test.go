package mysqltranslation

import (
	"testing"
	"time"
)

// TestJobLeaseBounds は短い回の従来期限と長い回の上限を保証する。
func TestJobLeaseBounds(t *testing.T) {
	if jobLease(1) != 2*time.Minute || jobLease(9) != 200*time.Second || jobLease(80) != 10*time.Minute {
		t.Fatal("unexpected translation lease")
	}
}
