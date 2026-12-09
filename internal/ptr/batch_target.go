package ptr

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/monbooru/monloader/internal/config"
	"github.com/monbooru/monloader/internal/shared/contract"
)

// PTRBatchTarget describes the configured personal account without exposing its
// Hydrus credentials. A live account read binds the identity to the repository.
func (e *Engine) PTRBatchTarget(ctx context.Context) (contract.PTRBatchTarget, error) {
	identity := e.client.contribIdentity()
	if identity.accessKey == "" || identity.accessKey == config.PublicAccessKey || identity.accessKey != e.AccessKey() {
		return contract.PTRBatchTarget{}, errors.New("no personal PTR account is available")
	}
	target, err := verifyPTRBatchTarget(ctx, e.client, identity)
	if err != nil {
		return contract.PTRBatchTarget{}, err
	}
	if e.client.contribIdentity() != identity || identity.accessKey != e.AccessKey() {
		return contract.PTRBatchTarget{}, ErrContribDestinationChanged
	}
	return target, nil
}

func verifyPTRBatchTarget(ctx context.Context, client *client, identity contribIdentity) (contract.PTRBatchTarget, error) {
	repository, err := url.Parse(identity.address)
	if err != nil || repository.Hostname() == "" || (repository.Scheme != "https" && repository.Scheme != "http") ||
		repository.User != nil || repository.RawQuery != "" || repository.ForceQuery || repository.Fragment != "" {
		return contract.PTRBatchTarget{}, errors.New("invalid PTR repository address")
	}
	raw, err := client.doContribAs(ctx, identity, http.MethodGet, "/account", nil, nil)
	if err != nil {
		return contract.PTRBatchTarget{}, err
	}
	account, err := parseAccountResponse(raw)
	if err != nil {
		return contract.PTRBatchTarget{}, err
	}
	if account.Key == "" || account.Banned || !account.Type.CanCreateMappings() ||
		(account.Expires != 0 && account.Expires <= time.Now().Unix()) {
		return contract.PTRBatchTarget{}, errors.New("the PTR account cannot contribute mapping additions")
	}
	digest := sha256.Sum256([]byte("monloader PTR account\x00" + identity.address + "\x00" + account.Key))
	return contract.PTRBatchTarget{Repository: identity.address, Account: hex.EncodeToString(digest[:])}, nil
}
