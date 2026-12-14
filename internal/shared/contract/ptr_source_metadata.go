package contract

// Stable reasons for the paired, metadata-only verification endpoint.
const (
	SourceDigestConflict       = "source_digest_conflict"
	SourceDigestInvalid        = "source_digest_invalid"
	SourceDigestMissing        = "source_digest_missing"
	SourceCategoriesMissing    = "source_categories_missing"
	SourcePostUnidentified     = "source_post_unidentified"
	SourcePostConflict         = "source_post_conflict"
	SourcePostUnavailable      = "source_post_unavailable"
	SourceLookupUnsupported    = "source_lookup_unsupported"
	SourceMetadataAuth         = "source_metadata_auth"
	SourceMetadataPermission   = "source_metadata_permission"
	SourceMetadataRateLimit    = "source_metadata_rate_limit"
	SourceMetadataHTTP         = "source_metadata_http"
	SourceMetadataNetwork      = "source_metadata_network"
	SourceMetadataUnavailable  = "source_metadata_unavailable"
	SourceMetadataIncompatible = "source_metadata_incompatible"
	SourceMetadataIncomplete   = "source_metadata_incomplete"
)

// Only bounded, application-owned messages are displayed or written to logs.
func SourceMetadataNote(code string) string {
	switch code {
	case SourceDigestConflict:
		return "source declares conflicting file fingerprints"
	case SourceDigestInvalid:
		return "source declares an invalid file fingerprint"
	case SourceDigestMissing:
		return "source declares no file fingerprint"
	case SourceCategoriesMissing:
		return "source has no usable categorized tags"
	case SourcePostUnidentified:
		return "source post ID could not be resolved"
	case SourcePostConflict:
		return "stored source post ID contradicts the source URL"
	case SourcePostUnavailable:
		return "source post does not exist or is unavailable"
	case SourceLookupUnsupported:
		return "source does not support this post lookup"
	case SourceMetadataAuth:
		return "source metadata authentication failed or is required"
	case SourceMetadataPermission:
		return "permission to read source metadata was denied"
	case SourceMetadataRateLimit:
		return "source metadata rate limit reached"
	case SourceMetadataHTTP:
		return "HTTP error while retrieving source metadata"
	case SourceMetadataNetwork:
		return "network error while retrieving source metadata"
	case SourceMetadataUnavailable:
		return "source metadata retrieval is temporarily unavailable"
	case SourceMetadataIncompatible:
		return "source metadata response is unreadable or incompatible"
	case SourceMetadataIncomplete:
		return "source metadata lacks a declared file fingerprint or categorized tags"
	default:
		return ""
	}
}
