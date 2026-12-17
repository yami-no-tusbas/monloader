package contract

import (
	"strings"
	"time"
)

// HistoryText describes observations, never current presence or causality.
func (i PTRBatchTaskItem) HistoryText() string {
	var parts []string
	for _, entry := range []struct {
		name string
		at   int64
	}{
		{"Receipt", i.ReceiptAt}, {"Verdict", i.OutcomeAt}, {"Last observed present", i.ObservedAt}, {"Snapshot through", i.CoveredThrough},
	} {
		if entry.at > 0 {
			parts = append(parts, entry.name+" "+time.Unix(entry.at, 0).UTC().Format(time.RFC3339))
		}
	}
	if i.DetailPurged {
		parts = append(parts, "Detailed log purged")
	}
	if i.Incomplete {
		parts = append(parts, "Incomplete history")
	}
	if i.Conflict {
		parts = append(parts, "Conflicting timestamps")
	}
	return strings.Join(parts, " · ")
}

func HistoryLabel(state string) string {
	switch state {
	case "acknowledged":
		return "Acknowledged"
	case "applied":
		return "Applied — historically observed"
	case "not_taken":
		return "Not taken"
	case "rescinded":
		return "Rescinded"
	case "history_unavailable":
		return "Application history unavailable"
	case "indeterminate":
		return "Indeterminate · awaiting reconciliation"
	}
	return state
}
func (i PTRBatchTaskItem) HistoryLabel() string { return HistoryLabel(i.State) }
