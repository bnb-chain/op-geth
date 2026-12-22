package txpool

import (
	"fmt"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/lru"
	"github.com/ethereum/go-ethereum/core/types"
)

// PackingAdmission is a local admission filter, never used by block import.
type PackingAdmission struct {
	ttl      time.Duration
	rejected *lru.Cache[common.Hash, rejection]
}

type rejection struct {
	until  time.Time
	reason error
}

// NewPackingAdmission creates a bounded, process-local cache. A zero TTL or
// capacity disables caching without disabling eviction.
func NewPackingAdmission(ttl time.Duration, capacity int) *PackingAdmission {
	a := &PackingAdmission{ttl: ttl}
	if ttl > 0 && capacity > 0 {
		a.rejected = lru.NewCache[common.Hash, rejection](capacity)
	}
	return a
}

func (a *PackingAdmission) remember(key common.Hash, reason error) {
	if a.rejected != nil {
		a.rejected.Add(key, rejection{until: time.Now().Add(a.ttl), reason: reason})
	}
}

func (a *PackingAdmission) lookup(key common.Hash) error {
	if a.rejected != nil {
		// Peek never extends the TTL. Leave expired entries for bounded eviction
		// so a concurrent refresh cannot be removed by a stale reader.
		if r, ok := a.rejected.Peek(key); ok && time.Now().Before(r.until) {
			return fmt.Errorf("local transaction policy (retry after %s): %w", r.until.UTC().Format(time.RFC3339Nano), r.reason)
		}
	}
	return nil
}

// CheckTx applies to both local and remote pool submissions.
func (a *PackingAdmission) CheckTx(tx *types.Transaction) error {
	if a.rejected != nil {
		return a.lookup(tx.Hash())
	}
	return nil
}

// Only the ordinary opBNB pool supports policy eviction. Keep the SubPool
// contract unchanged for other chains, blob pools and simulation backends.
type packingSubPool interface {
	SetPackingAdmission(*PackingAdmission)
	RemovePackingTx(common.Hash)
}

// RejectPackingTx records the exact hash before eviction. A concurrent add
// either finishes before removal or sees the rejection under the pool lock.
func (p *TxPool) RejectPackingTx(hash common.Hash, reason error) {
	if p.admission == nil || reason == nil {
		return
	}
	p.admission.remember(hash, reason)
	for _, subpool := range p.subpools {
		if s, ok := subpool.(packingSubPool); ok {
			s.RemovePackingTx(hash)
		}
	}
}
