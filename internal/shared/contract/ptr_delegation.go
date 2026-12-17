package contract

// A transfer request carries only a lookup key. The receiver reads the complete
// immutable manifest from its configured, authenticated MonBooru peer.
type PTRBatchTransfer struct {
	Scope string `json:"scope"`
}

type PTRBatchMember struct {
	Preparation string             `json:"preparation,omitempty"`
	Evidence    *PTRSourceEvidence `json:"evidence,omitempty"`
	Operation   string             `json:"operation"`
	ImageID     int64              `json:"image_id"`
	SHA256      string             `json:"sha256"`
	LocalTag    string             `json:"local_tag"`
	Spelling    string             `json:"spelling"`
	Ideal       string             `json:"ideal"`
	Site        string             `json:"site"`
	PostID      string             `json:"post_id"`
}

type PTRBatchManifest struct {
	Version     int              `json:"version,omitempty"`
	Scope       string           `json:"scope"`
	JobID       int64            `json:"job_id"`
	ConfirmedAt int64            `json:"confirmed_at"`
	Target      PTRBatchTarget   `json:"target"`
	Members     []PTRBatchMember `json:"members"`
}

type PTRBatchRevalidation struct {
	State string                  `json:"state"`
	Proof *PTRBatchMappingRequest `json:"proof,omitempty"`
}

type PTRBatchTaskItem struct {
	ReceiptAt      int64 `json:"receipt_at,omitempty"`
	OutcomeAt      int64 `json:"outcome_at,omitempty"`
	ObservedAt     int64 `json:"observed_present_at,omitempty"`
	CoveredThrough int64 `json:"covered_through,omitempty"`
	DetailPurged   bool  `json:"detail_purged,omitempty"`
	Incomplete     bool  `json:"history_incomplete,omitempty"`
	Conflict       bool  `json:"history_conflict,omitempty"`

	Operation  string `json:"operation"`
	Spelling   string `json:"spelling"`
	State      string `json:"state"`
	Diagnostic string `json:"diagnostic,omitempty"`
	ProofCode  string `json:"proof_code,omitempty"`
	EventAt    int64  `json:"event_at,omitempty"`
	ReadyAt    int64  `json:"ready_at,omitempty"`
}

type PTRBatchTask struct {
	ProjectedAt int64 `json:"projected_at,omitempty"`

	Scope       string             `json:"scope"`
	JobID       int64              `json:"job_id"`
	ConfirmedAt int64              `json:"confirmed_at"`
	Control     string             `json:"control"`
	Items       []PTRBatchTaskItem `json:"items"`
}

type PTRBatchControl struct {
	Action string `json:"action"`
}

func (m PTRBatchMember) Matches(req PTRBatchMappingRequest) bool {
	return m.Operation == req.Operation && m.SHA256 == req.SHA256 &&
		m.Spelling == req.Spelling && m.Ideal == req.Ideal && m.Site == req.Site && m.PostID == req.PostID
}
