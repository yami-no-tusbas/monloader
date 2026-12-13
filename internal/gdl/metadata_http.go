package gdl

import (
	"errors"
	"regexp"
	"strconv"

	"github.com/monbooru/monloader/internal/outcome"
)

var metadataHTTPCode = regexp.MustCompile(`(?:\bhttp(?:error)?[\s:'’"]+([45][0-9]{2})\b|\b(401|403|404|429|503) (?:unauthorized|forbidden|not found|too many requests|service unavailable)\b)`)

// MetadataHTTPStatus extracts an explicitly reported HTTP status from the
// extractor's diagnostic, without exporting stderr or URLs.
func MetadataHTTPStatus(err error) int {
	var coded *outcome.CodedError
	if !errors.As(err, &coded) {
		return 0
	}
	matches := metadataHTTPCode.FindStringSubmatch(errorText(coded.Msg))
	if len(matches) == 0 {
		return 0
	}
	if matches[1] == "" {
		matches[1] = matches[2]
	}
	status, _ := strconv.Atoi(matches[1])
	return status
}
