package blobkit

import (
	"context"
	"errors"
	"strings"
)

// ReconciliationReport records orphan objects, ghost records, and repaired inconsistencies.
type ReconciliationReport struct {
	TotalChecked   int64    `json:"total_checked"`
	OrphanObjects  []string `json:"orphan_objects"`  // present in storage but missing in registry
	GhostRecords   []string `json:"ghost_records"`   // present in registry (StateCommitted) but missing in storage
	MismatchedSize []string `json:"mismatched_size"` // length mismatch between registry and storage
	Repaired       int64    `json:"repaired"`        // records or objects repaired (when dryRun is false)
}

// Reconcile audits and synchronizes database registry state with physical storage backends.
// It detects orphan files (present in driver but absent from registry) and ghost records
// (marked committed in registry but missing in physical storage).
// If dryRun is false, ghost records are marked as StateDeleted.
func (c *Client) Reconcile(ctx context.Context, dryRun bool) (*ReconciliationReport, error) {
	if c.registry == nil {
		return nil, WrapError("reconcile", "", "", errors.New("registry required for reconciliation"))
	}

	report := &ReconciliationReport{
		OrphanObjects:  make([]string, 0),
		GhostRecords:   make([]string, 0),
		MismatchedSize: make([]string, 0),
	}

	// 1. Audit all committed registry records using keyset pagination when supported
	// so live ghost repairs (which transition status away from COMMITTED) never shift
	// subsequent page offsets.
	const reconcileBatchSize = 1000
	keysetStore, hasKeyset := c.registry.(KeysetReconcileStore)
	afterObjectID := ""
	offset := 0
	for {
		var (
			recs []Record
			err  error
		)
		if hasKeyset {
			recs, err = keysetStore.FindCommittedAfter(ctx, afterObjectID, reconcileBatchSize)
		} else {
			recs, err = c.registry.Find(ctx, Filter{
				Status: StateCommitted,
				Limit:  reconcileBatchSize,
				Offset: offset,
			})
		}
		if err != nil {
			return nil, WrapError("reconcile_find_records", "", "", err)
		}
		if len(recs) == 0 {
			break
		}

		for _, rec := range recs {
			select {
			case <-ctx.Done():
				return report, ctx.Err()
			default:
			}

			report.TotalChecked++

			driver, rErr := c.router.Select(ctx, RouteContext{
				Op:             OpHead,
				Key:            rec.Key,
				ForcedProvider: rec.Provider,
			})
			if rErr != nil {
				continue
			}

			headObj, headErr := driver.Head(ctx, rec.Key)
			if headErr != nil {
				if IsNotFound(headErr) {
					report.GhostRecords = append(report.GhostRecords, rec.ObjectID)
					if !dryRun {
						if err := c.registry.UpdateStatus(ctx, rec.ObjectID, StateDeleted); err == nil {
							report.Repaired++
							c.evictCache(rec.ObjectID, rec.Key)
						}
					}
				}
				continue
			}

			if headObj.Size != rec.Size {
				report.MismatchedSize = append(report.MismatchedSize, rec.Key)
			}
		}

		if len(recs) < reconcileBatchSize {
			break
		}
		if hasKeyset {
			afterObjectID = recs[len(recs)-1].ObjectID
		} else {
			offset += len(recs)
		}
	}

	// 2. Audit storage drivers for orphan files (batched key lookup when supported)
	batchStore, hasBatchKeys := c.registry.(BatchLookupStore)
	drivers := c.router.AllDrivers()
	for _, d := range drivers {
		select {
		case <-ctx.Done():
			return report, ctx.Err()
		default:
		}

		var cursor string
		for {
			listRes, lErr := d.List(ctx, ListOptions{Cursor: cursor, Limit: 1000})
			if lErr != nil {
				break
			}

			if hasBatchKeys && len(listRes.Objects) > 0 {
				cleanKeys := make([]string, 0, len(listRes.Objects))
				for _, obj := range listRes.Objects {
					if ck := strings.TrimLeft(obj.Key, "/"); ck != "" {
						cleanKeys = append(cleanKeys, ck)
					}
				}
				recs, batchErr := batchStore.GetByKeys(ctx, cleanKeys)
				if batchErr == nil {
					recByKey := make(map[string]*Record, len(recs))
					for i := range recs {
						r := &recs[i]
						recByKey[r.Key] = r
					}
					for _, obj := range listRes.Objects {
						report.TotalChecked++
						cleanKey := strings.TrimLeft(obj.Key, "/")
						regRec, ok := recByKey[cleanKey]
						if !ok || regRec.Status != StateCommitted {
							report.OrphanObjects = append(report.OrphanObjects, obj.Key)
						}
					}
				} else {
					for _, obj := range listRes.Objects {
						report.TotalChecked++
						cleanKey := strings.TrimLeft(obj.Key, "/")
						regRec, regErr := c.registry.GetByKey(ctx, cleanKey)
						if regErr != nil || regRec == nil || regRec.Status != StateCommitted {
							report.OrphanObjects = append(report.OrphanObjects, obj.Key)
						}
					}
				}
			} else {
				for _, obj := range listRes.Objects {
					report.TotalChecked++
					cleanKey := strings.TrimLeft(obj.Key, "/")
					regRec, regErr := c.registry.GetByKey(ctx, cleanKey)
					if regErr != nil || regRec == nil || regRec.Status != StateCommitted {
						report.OrphanObjects = append(report.OrphanObjects, obj.Key)
					}
				}
			}

			if !listRes.IsTruncated || listRes.NextCursor == "" {
				break
			}
			cursor = listRes.NextCursor
		}
	}

	return report, nil
}
