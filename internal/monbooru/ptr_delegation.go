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

func (c *Client) PTRBatchManifest(ctx context.Context, scope string) (contract.PTRBatchManifest, error) {
	var manifest contract.PTRBatchManifest
	err := c.readDelegatedPTR(ctx, "/"+url.PathEscape(scope)+"/manifest", &manifest, 10*time.Second)
	return manifest, err
}

func (c *Client) RevalidatePTRBatch(ctx context.Context, scope, operation string) (contract.PTRBatchRevalidation, error) {
	var proof contract.PTRBatchRevalidation
	err := c.readDelegatedPTR(ctx, "/"+url.PathEscape(scope)+"/operations/"+url.PathEscape(operation)+"/revalidate", &proof, 30*time.Second)
	return proof, err
}

func (c *Client) readDelegatedPTR(ctx context.Context, path string, out any, timeout time.Duration) error {
	peer := c.cfg.Current().Monbooru
	if peer.Held() {
		return errors.New("MonBooru pairing is unavailable")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	resp, body, err := c.do(ctx, http.MethodGet, strings.TrimRight(peer.APIURL, "/")+"/api/v1/ptr-batches"+path, "", nil, peer.APIToken)
	if err != nil {
		return err
	}
	switch resp.StatusCode {
	case http.StatusNotFound, http.StatusForbidden:
		return ErrPTRBatchUnauthorized
	case http.StatusOK:
	default:
		return errors.New("paired MonBooru batch endpoint unavailable")
	}
	current := c.cfg.Current().Monbooru
	if current.Held() || current.APIURL != peer.APIURL || current.APIToken != peer.APIToken {
		return errors.New("MonBooru pairing changed during batch verification")
	}
	return json.Unmarshal(body, out)
}

func (c *Client) PTRNativeReadiness(ctx context.Context, scope string, operations []string) (contract.PTRNativeReadiness, error) {
	var result contract.PTRNativeReadiness
	query := url.Values{"operations": {strings.Join(operations, ",")}}
	err := c.readDelegatedPTR(ctx, "/"+url.PathEscape(scope)+"/native-readiness?"+query.Encode(), &result, contract.PTRSourceLifetime-30*time.Second)
	return result, err
}
