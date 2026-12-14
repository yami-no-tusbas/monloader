package contract

import "time"

type VerifyBooruPostRequest struct {
	Site      string `json:"site"`
	PostID    string `json:"post_id,omitempty"`
	MD5       string `json:"md5,omitempty"`
	SourceURL string `json:"source_url,omitempty"`
}
type VerifiedBooruTag struct {
	Category string `json:"category"`
	Name     string `json:"name"`
}
type VerifiedBooruFile struct {
	MD5  string             `json:"md5"`
	Tags []VerifiedBooruTag `json:"tags"`
}
type VerifyBooruPostResponse struct {
	PostID     string              `json:"post_id"`
	VerifiedAt time.Time           `json:"verified_at"`
	Files      []VerifiedBooruFile `json:"files"`
}
type BulkContribPreviewRequest struct {
	SHA256 string   `json:"sha256"`
	Tags   []string `json:"tags"`
}
type BulkContribVerdict struct {
	DiagnosticCode string `json:"diagnostic_code,omitempty"`
	Note           string `json:"note,omitempty"`
	Tag            string `json:"tag"`
	PTR            string `json:"ptr,omitempty"`
	Ideal          string `json:"ideal,omitempty"`
	State          string `json:"state"`
}
type BulkContribPreviewResponse struct {
	Mappings []BulkContribVerdict `json:"mappings"`
}

type PTRBatchTarget struct {
	Repository string `json:"repository"`
	Account    string `json:"account"`
}

type PTRBatchMappingRequest struct {
	Operation  string         `json:"operation"`
	Scope      string         `json:"scope"`
	Target     PTRBatchTarget `json:"target"`
	SHA256     string         `json:"sha256"`
	MD5        string         `json:"md5"`
	Spelling   string         `json:"spelling"`
	Ideal      string         `json:"ideal"`
	Site       string         `json:"site"`
	PostID     string         `json:"post_id"`
	VerifiedAt time.Time      `json:"verified_at"`
}

type PTRBatchMappingResponse struct {
	State      string `json:"state"`
	RetryAfter int64  `json:"retry_after,omitempty"`
}
