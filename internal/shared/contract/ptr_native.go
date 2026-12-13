package contract

import "time"

// SourceEvidence is bound by the confirmed scope and authenticated peer.
// The SHA-256, post, canonical tag and destination are in its enclosing member.
type PTRSourceEvidence struct {
	SourceURLDigest string           `json:"source_url_digest,omitempty"`
	MD5             string           `json:"md5"`
	VerifiedAt      time.Time        `json:"verified_at"`
	Original        VerifiedBooruTag `json:"original"`
}

func (p *PTRSourceEvidence) Fresh(now time.Time) bool {
	return p != nil && len(p.MD5) == 32 && p.Original.Name != "" && p.Original.Category != "" &&
		!p.VerifiedAt.IsZero() && !p.VerifiedAt.Before(now.Add(-5*time.Minute)) && !p.VerifiedAt.After(now.Add(time.Minute))
}

type PTRNativeReadiness struct {
	Scope      string                         `json:"scope"`
	Operations map[string]PTRNativeItemStatus `json:"operations"`
}

type PTRNativeItemStatus struct {
	State     string `json:"state"`
	DeletedAt int64  `json:"deleted_at,omitempty"`
}
