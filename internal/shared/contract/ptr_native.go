package contract

import (
	"encoding/hex"
	"time"
)

// SourceEvidence is bound by the confirmed scope and authenticated peer.
// The SHA-256, post, canonical tag and destination are in its enclosing member.
type PTRSourceEvidence struct {
	SourceURLDigest string           `json:"source_url_digest,omitempty"`
	MD5             string           `json:"md5"`
	VerifiedAt      time.Time        `json:"verified_at"`
	Original        VerifiedBooruTag `json:"original"`
}

const (
	PTRSourceLifetime    = 5 * time.Minute
	PTRRenewableManifest = 3
	PTRProofBlocked      = "proof_blocked"
	PTRProofMissing      = "proof_missing"
	PTRProofExpired      = "proof_expired"
	PTRProofInvalid      = "proof_invalid"
	PTRProofUnavailable  = "proof_unavailable"
	PTRProofChecking     = "proof_checking"
	PTRProofValid        = "proof_valid"
)

func (p *PTRSourceEvidence) Issue(now time.Time) string {
	if p == nil {
		return PTRProofMissing
	}
	if _, err := hex.DecodeString(p.MD5); err != nil || len(p.MD5) != 32 || p.Original.Name == "" ||
		p.Original.Category == "" || p.VerifiedAt.IsZero() || p.VerifiedAt.After(now.Add(time.Minute)) {
		return PTRProofInvalid
	}
	if p.VerifiedAt.Before(now.Add(-PTRSourceLifetime)) {
		return PTRProofExpired
	}
	return ""
}

func (p *PTRSourceEvidence) Fresh(now time.Time) bool { return p.Issue(now) == "" }

func PTRProofMessage(code string) string {
	switch code {
	case PTRProofMissing:
		return "Source attestation is missing. Run a new simulation and review it."
	case PTRProofExpired:
		return "Source attestation expired. Run a new simulation and review it."
	case PTRProofInvalid:
		return "Source attestation is invalid. Run a new simulation and review it."
	case PTRProofUnavailable:
		return "Source verification could not be completed."
	case PTRProofChecking:
		return "Checking source attestations."
	}
	return ""
}

type PTRNativeReadiness struct {
	Scope      string                         `json:"scope"`
	Operations map[string]PTRNativeItemStatus `json:"operations"`
}

type PTRNativeItemStatus struct {
	State      string     `json:"state"`
	ProofCode  string     `json:"proof_code,omitempty"`
	Diagnostic string     `json:"diagnostic,omitempty"`
	VerifiedAt *time.Time `json:"verified_at,omitempty"`
	DeletedAt  int64      `json:"deleted_at,omitempty"`
}
