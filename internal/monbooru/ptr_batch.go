package monbooru

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

var ErrPTRBatchUnauthorized = errors.New("no active confirmed PTR mapping")

// PTRBatchAuthorization reads from the configured peer. The incoming dispatch
// only supplies lookup keys and cannot choose the callback address.
func (c *Client) PTRBatchAuthorization(ctx context.Context, scope, operation string) (contract.PTRBatchMappingRequest, error) {
	var mapping contract.PTRBatchMappingRequest
	peer := c.cfg.Current().Monbooru
	if peer.Held() {
		return mapping, errors.New("MonBooru pairing is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	path := "/api/v1/ptr-batches/" + url.PathEscape(scope) + "/operations/" + url.PathEscape(operation)
	resp, body, err := c.do(ctx, http.MethodGet, strings.TrimRight(peer.APIURL, "/")+path, "", nil, peer.APIToken)
	if err != nil {
		return mapping, err
	}
	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusForbidden {
		return mapping, ErrPTRBatchUnauthorized
	}
	if resp.StatusCode != http.StatusOK {
		return mapping, errors.New("MonBooru authorization is unavailable")
	}
	if current := c.cfg.Current().Monbooru; current.Held() || current.APIURL != peer.APIURL || current.APIToken != peer.APIToken {
		return mapping, errors.New("MonBooru pairing changed while verifying the batch")
	}
	err = json.Unmarshal(body, &mapping)
	return mapping, err
}
