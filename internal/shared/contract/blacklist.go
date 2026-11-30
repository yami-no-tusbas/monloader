package contract

import "time"

// These types describe the paired blacklist API shared by both apps.
type BlacklistSite struct {
	ID            string     `json:"id"`
	Name          string     `json:"name"`
	LastReached   *time.Time `json:"last_reached,omitempty"`
	ActiveWatches int        `json:"active_watches"`
	RuleCount     int        `json:"rule_count"`
	Present       bool       `json:"present"`
}

type BlacklistOptions struct {
	GlobalPresent bool            `json:"global_present"`
	Sites         []BlacklistSite `json:"sites"`
}

type BlacklistAddRequest struct {
	Tag    string   `json:"tag"`
	Global bool     `json:"global"`
	Sites  []string `json:"sites"`
}

type BlacklistAddResult struct {
	Added   []string `json:"added"`
	Present []string `json:"present"`
}
