package ptr

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/monbooru/monloader/internal/shared/contract"
)

var ErrBatchAuthorization = errors.New("mapping does not match its confirmed authorization")

func batchAuthorizationBody(mapping contract.PTRBatchMappingRequest) ([]byte, error) {
	mapping.VerifiedAt = time.Time{}
	return json.Marshal(mapping)
}

// RecordBatchAuthorization persists the immutable binding returned by
// MonBooru. A resumed dispatch may prove freshness again for the same mapping.
func (s *ContribStore) RecordBatchAuthorization(ctx context.Context, request, confirmed contract.PTRBatchMappingRequest) error {
	if !request.VerifiedAt.Equal(confirmed.VerifiedAt) {
		return ErrBatchAuthorization
	}
	request.VerifiedAt, confirmed.VerifiedAt = time.Time{}, time.Time{}
	if request != confirmed {
		return ErrBatchAuthorization
	}
	raw, err := batchAuthorizationBody(confirmed)
	if err != nil {
		return err
	}
	var scope string
	err = s.db.QueryRowContext(ctx, `INSERT INTO contrib_batch_authorizations(operation,scope,mapping,authorized_at)
		VALUES(?,?,?,?) ON CONFLICT(operation) DO UPDATE SET mapping=excluded.mapping
		WHERE contrib_batch_authorizations.scope=excluded.scope AND contrib_batch_authorizations.mapping=excluded.mapping
		RETURNING scope`, confirmed.Operation, confirmed.Scope, string(raw), time.Now().Unix()).Scan(&scope)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBatchAuthorization
	}
	return err
}

func (s *ContribStore) CheckBatchAuthorization(ctx context.Context, mapping contract.PTRBatchMappingRequest) error {
	raw, err := batchAuthorizationBody(mapping)
	if err != nil {
		return err
	}
	var scope string
	err = s.db.QueryRowContext(ctx, `SELECT scope FROM contrib_batch_authorizations
		WHERE operation=? AND scope=? AND mapping=?`, mapping.Operation, mapping.Scope, string(raw)).Scan(&scope)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrBatchAuthorization
	}
	return err
}
