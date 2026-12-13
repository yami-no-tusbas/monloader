package contrib

import (
	"context"

	"github.com/monbooru/monloader/internal/ptr"
	"github.com/monbooru/monloader/internal/shared/contract"
)

// BatchSender binds filtering and native transport to the confirmed
// account and repository. Chunking and scheduling are owned by pipeline.
type BatchSender interface {
	Service
	PrepareBatchSender(context.Context, contract.PTRBatchTarget) (*ptr.TagFilter, func(context.Context, *ptr.C2SUpdate) error, error)
}
