package sql

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/suhwr/blobkit"
)

// Store implements blobkit.MetadataStore for any standard SQL database.
type Store struct {
	db      *sql.DB
	dialect Dialect

	qSave                      string
	qGetByID                   string
	qGetByKey                  string
	qUpdateStatusDeleted       string
	qUpdateStatusOther         string
	qUpdateMetadata            string
	qUpdateFilename            string
	qHardDelete                string
	qFindCommittedAfter        string
	qSaveSession               string
	qGetSession                string
	qDeleteSession             string
	qFindStaleSessions         string
	qFindStaleTerminalSessions string
}

// Option configures Store settings.
type Option func(*Store)

const recordSelectColumns = `object_id, namespace, owner_id, storage_key, bucket, provider,
	mime_type, size, checksum_sha256, etag, original_filename,
	visibility, status, metadata, retention_until, expires_at,
	legal_hold, client_checksum, created_at, updated_at, deleted_at`

// NewStore creates a new SQL-backed MetadataStore.
func NewStore(db *sql.DB, dialect Dialect, opts ...Option) (*Store, error) {
	if db == nil {
		return nil, errors.New("blobkit/sql: database connection cannot be nil")
	}
	s := &Store{
		db:      db,
		dialect: dialect,
	}
	for _, opt := range opts {
		opt(s)
	}
	s.initQueries()
	return s, nil
}

func (s *Store) initQueries() {
	var upsertRecordClause, upsertSessionClause string
	switch s.dialect {
	case DialectPostgres:
		upsertRecordClause = `ON CONFLICT (object_id) DO UPDATE SET
			namespace = EXCLUDED.namespace,
			owner_id = EXCLUDED.owner_id,
			storage_key = EXCLUDED.storage_key,
			bucket = EXCLUDED.bucket,
			provider = EXCLUDED.provider,
			mime_type = EXCLUDED.mime_type,
			size = EXCLUDED.size,
			checksum_sha256 = EXCLUDED.checksum_sha256,
			etag = EXCLUDED.etag,
			original_filename = EXCLUDED.original_filename,
			visibility = EXCLUDED.visibility,
			status = EXCLUDED.status,
			metadata = EXCLUDED.metadata,
			retention_until = EXCLUDED.retention_until,
			expires_at = EXCLUDED.expires_at,
			legal_hold = EXCLUDED.legal_hold,
			client_checksum = EXCLUDED.client_checksum,
			updated_at = EXCLUDED.updated_at,
			deleted_at = EXCLUDED.deleted_at`
		upsertSessionClause = `ON CONFLICT (session_id) DO UPDATE SET
			object_id = EXCLUDED.object_id,
			storage_key = EXCLUDED.storage_key,
			bucket = EXCLUDED.bucket,
			provider = EXCLUDED.provider,
			upload_id = EXCLUDED.upload_id,
			part_size = EXCLUDED.part_size,
			total_size = EXCLUDED.total_size,
			status = EXCLUDED.status,
			parts = EXCLUDED.parts,
			expires_at = EXCLUDED.expires_at`
	default: // SQLite
		upsertRecordClause = `ON CONFLICT (object_id) DO UPDATE SET
			namespace = excluded.namespace,
			owner_id = excluded.owner_id,
			storage_key = excluded.storage_key,
			bucket = excluded.bucket,
			provider = excluded.provider,
			mime_type = excluded.mime_type,
			size = excluded.size,
			checksum_sha256 = excluded.checksum_sha256,
			etag = excluded.etag,
			original_filename = excluded.original_filename,
			visibility = excluded.visibility,
			status = excluded.status,
			metadata = excluded.metadata,
			retention_until = excluded.retention_until,
			expires_at = excluded.expires_at,
			legal_hold = excluded.legal_hold,
			client_checksum = excluded.client_checksum,
			updated_at = excluded.updated_at,
			deleted_at = excluded.deleted_at`
		upsertSessionClause = `ON CONFLICT (session_id) DO UPDATE SET
			object_id = excluded.object_id,
			storage_key = excluded.storage_key,
			bucket = excluded.bucket,
			provider = excluded.provider,
			upload_id = excluded.upload_id,
			part_size = excluded.part_size,
			total_size = excluded.total_size,
			status = excluded.status,
			parts = excluded.parts,
			expires_at = excluded.expires_at`
	}

	s.qSave = fmt.Sprintf(`INSERT INTO blobkit_records (
		object_id, namespace, owner_id, storage_key, bucket, provider,
		mime_type, size, checksum_sha256, etag, original_filename,
		visibility, status, metadata, retention_until, expires_at,
		legal_hold, client_checksum, created_at, updated_at, deleted_at
	) VALUES (%s) %s;`, s.dialect.Placeholders(1, 21), upsertRecordClause)

	s.qGetByID = fmt.Sprintf(`SELECT %s FROM blobkit_records WHERE object_id = %s;`,
		recordSelectColumns, s.dialect.Placeholder(1))
	s.qGetByKey = fmt.Sprintf(`SELECT %s FROM blobkit_records WHERE storage_key = %s;`,
		recordSelectColumns, s.dialect.Placeholder(1))
	s.qUpdateStatusDeleted = fmt.Sprintf(`UPDATE blobkit_records SET status = %s, updated_at = %s, deleted_at = %s WHERE object_id = %s;`,
		s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3), s.dialect.Placeholder(4))
	s.qUpdateStatusOther = fmt.Sprintf(`UPDATE blobkit_records SET status = %s, updated_at = %s, deleted_at = NULL WHERE object_id = %s;`,
		s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3))
	s.qUpdateMetadata = fmt.Sprintf(`UPDATE blobkit_records SET metadata = %s, updated_at = %s WHERE object_id = %s;`,
		s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3))
	s.qUpdateFilename = fmt.Sprintf(`UPDATE blobkit_records SET original_filename = %s, updated_at = %s WHERE object_id = %s;`,
		s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3))
	s.qHardDelete = fmt.Sprintf(`DELETE FROM blobkit_records WHERE object_id = %s;`,
		s.dialect.Placeholder(1))
	s.qFindCommittedAfter = fmt.Sprintf(`SELECT %s FROM blobkit_records WHERE status = %s AND object_id > %s ORDER BY object_id ASC LIMIT %s;`,
		recordSelectColumns, s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3))

	s.qSaveSession = fmt.Sprintf(`INSERT INTO blobkit_sessions (
		session_id, object_id, storage_key, bucket, provider, upload_id,
		part_size, total_size, status, parts, expires_at, created_at
	) VALUES (%s) %s;`, s.dialect.Placeholders(1, 12), upsertSessionClause)
	s.qGetSession = fmt.Sprintf(`SELECT
		session_id, object_id, storage_key, bucket, provider, upload_id,
		part_size, total_size, status, parts, expires_at, created_at
	FROM blobkit_sessions WHERE session_id = %s;`, s.dialect.Placeholder(1))
	s.qDeleteSession = fmt.Sprintf(`DELETE FROM blobkit_sessions WHERE session_id = %s;`,
		s.dialect.Placeholder(1))
	s.qFindStaleSessions = fmt.Sprintf(`SELECT
		session_id, object_id, storage_key, bucket, provider, upload_id,
		part_size, total_size, status, parts, expires_at, created_at
	FROM blobkit_sessions
	WHERE status = %s AND expires_at <= %s
	ORDER BY expires_at ASC
	LIMIT %s;`, s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3))
	s.qFindStaleTerminalSessions = fmt.Sprintf(`SELECT
		session_id, object_id, storage_key, bucket, provider, upload_id,
		part_size, total_size, status, parts, expires_at, created_at
	FROM blobkit_sessions
	WHERE status IN (%s, %s) AND expires_at <= %s
	ORDER BY expires_at ASC
	LIMIT %s;`, s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3), s.dialect.Placeholder(4))
}

func encodeMetadataJSON(metadata map[string]string) (string, error) {
	if len(metadata) == 0 {
		return "{}", nil
	}
	b, err := json.Marshal(metadata)
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// DB returns the underlying sql.DB instance.
func (s *Store) DB() *sql.DB {
	return s.db
}

// Dialect returns the active dialect.
func (s *Store) Dialect() Dialect {
	return s.dialect
}

// Close closes the database connection pool.
func (s *Store) Close() error {
	return s.db.Close()
}

// Save creates or updates an object record in the SQL registry.
func (s *Store) Save(ctx context.Context, record *blobkit.Record) error {
	if record == nil || record.ObjectID == "" {
		return blobkit.ErrInvalidID
	}

	metaJSON, err := encodeMetadataJSON(record.Metadata)
	if err != nil {
		return fmt.Errorf("marshal metadata: %w", err)
	}

	now := time.Now().UTC()
	createdAt := record.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	updatedAt := now

	_, err = s.db.ExecContext(ctx, s.qSave,
		record.ObjectID,
		record.Namespace,
		record.OwnerID,
		record.Key,
		record.Bucket,
		record.Provider,
		record.MIMEType,
		record.Size,
		record.ChecksumSHA256,
		record.ETag,
		record.OriginalFilename,
		string(record.Visibility),
		string(record.Status),
		metaJSON,
		record.RetentionUntil,
		record.ExpiresAt,
		record.LegalHold,
		record.ClientChecksum,
		createdAt,
		updatedAt,
		record.DeletedAt,
	)
	if err != nil {
		return fmt.Errorf("sql save record: %w", err)
	}

	record.CreatedAt = createdAt
	record.UpdatedAt = updatedAt
	return nil
}

// GetByID retrieves an active record by its logical ObjectID.
func (s *Store) GetByID(ctx context.Context, objectID string) (*blobkit.Record, error) {
	if objectID == "" {
		return nil, blobkit.ErrInvalidID
	}

	row := s.db.QueryRowContext(ctx, s.qGetByID, objectID)
	rec, err := s.scanRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, blobkit.ErrObjectNotFound
		}
		return nil, fmt.Errorf("sql get by id: %w", err)
	}

	if rec.Status == blobkit.StateDeleted {
		return nil, blobkit.ErrObjectNotFound
	}

	return rec, nil
}

// GetByKey retrieves an active record by its physical storage key.
func (s *Store) GetByKey(ctx context.Context, key string) (*blobkit.Record, error) {
	if key == "" {
		return nil, blobkit.ErrInvalidKey
	}

	row := s.db.QueryRowContext(ctx, s.qGetByKey, key)
	rec, err := s.scanRecord(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, blobkit.ErrObjectNotFound
		}
		return nil, fmt.Errorf("sql get by key: %w", err)
	}

	if rec.Status == blobkit.StateDeleted {
		return nil, blobkit.ErrObjectNotFound
	}

	return rec, nil
}

// Find queries records matching filter criteria.
func (s *Store) Find(ctx context.Context, filter blobkit.Filter) ([]blobkit.Record, error) {
	var whereClauses []string
	var args []any
	argIdx := 1

	if filter.ObjectID != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("object_id = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, filter.ObjectID)
		argIdx++
	}
	if filter.Key != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("storage_key = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, filter.Key)
		argIdx++
	}
	if filter.Namespace != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("(namespace = %s OR namespace LIKE %s)", s.dialect.Placeholder(argIdx), s.dialect.Placeholder(argIdx+1)))
		args = append(args, filter.Namespace, filter.Namespace+"/%")
		argIdx += 2
	}
	if filter.OwnerID != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("owner_id = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, filter.OwnerID)
		argIdx++
	}
	if filter.MIMEType != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("mime_type = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, filter.MIMEType)
		argIdx++
	}
	if filter.OriginalFilename != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("original_filename = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, filter.OriginalFilename)
		argIdx++
	}
	if filter.Status != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("status = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, string(filter.Status))
		argIdx++
	}
	if filter.Provider != "" {
		whereClauses = append(whereClauses, fmt.Sprintf("provider = %s", s.dialect.Placeholder(argIdx)))
		args = append(args, filter.Provider)
		argIdx++
	}
	if len(filter.Providers) > 0 {
		placeholders := make([]string, len(filter.Providers))
		for i, p := range filter.Providers {
			placeholders[i] = s.dialect.Placeholder(argIdx)
			args = append(args, p)
			argIdx++
		}
		whereClauses = append(whereClauses, fmt.Sprintf("provider IN (%s)", strings.Join(placeholders, ", ")))
	}
	if filter.CreatedAfter != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at >= %s", s.dialect.Placeholder(argIdx)))
		args = append(args, *filter.CreatedAfter)
		argIdx++
	}
	if filter.CreatedBefore != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("created_at <= %s", s.dialect.Placeholder(argIdx)))
		args = append(args, *filter.CreatedBefore)
		argIdx++
	}
	if filter.UpdatedBefore != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("updated_at <= %s", s.dialect.Placeholder(argIdx)))
		args = append(args, *filter.UpdatedBefore)
		argIdx++
	}
	if filter.DeletedBefore != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("deleted_at <= %s", s.dialect.Placeholder(argIdx)))
		args = append(args, *filter.DeletedBefore)
		argIdx++
	}
	if filter.ExpiresBefore != nil {
		whereClauses = append(whereClauses, fmt.Sprintf("expires_at IS NOT NULL AND expires_at <= %s", s.dialect.Placeholder(argIdx)))
		args = append(args, *filter.ExpiresBefore)
		argIdx++
	}
	if filter.ExcludeLocked {
		nowUTC := time.Now().UTC()
		whereClauses = append(whereClauses, fmt.Sprintf("legal_hold = %s AND (retention_until IS NULL OR retention_until <= %s)",
			s.dialect.Placeholder(argIdx), s.dialect.Placeholder(argIdx+1)))
		args = append(args, false, nowUTC)
		argIdx += 2
	}

	whereSQL := ""
	if len(whereClauses) > 0 {
		whereSQL = "WHERE " + strings.Join(whereClauses, " AND ")
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 100
	}
	if limit > 1000 {
		limit = 1000
	}

	query := fmt.Sprintf(`SELECT
		object_id, namespace, owner_id, storage_key, bucket, provider,
		mime_type, size, checksum_sha256, etag, original_filename,
		visibility, status, metadata, retention_until, expires_at,
		legal_hold, client_checksum, created_at, updated_at, deleted_at
	FROM blobkit_records
	%s
	ORDER BY created_at DESC
	LIMIT %s OFFSET %s;`, whereSQL, s.dialect.Placeholder(argIdx), s.dialect.Placeholder(argIdx+1))

	args = append(args, limit, filter.Offset)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("sql find query: %w", err)
	}
	defer rows.Close()

	var results []blobkit.Record
	for rows.Next() {
		rec, err := s.scanRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("sql scan record: %w", err)
		}

		// Filter user-defined metadata in Go for universal dialect parity
		if len(filter.Metadata) > 0 {
			match := true
			for k, v := range filter.Metadata {
				if rec.Metadata == nil || rec.Metadata[k] != v {
					match = false
					break
				}
			}
			if !match {
				continue
			}
		}

		results = append(results, *rec)
	}

	return results, rows.Err()
}

// UpdateStatus transitions an object lifecycle state.
func (s *Store) UpdateStatus(ctx context.Context, objectID string, status blobkit.LifecycleState) error {
	if objectID == "" {
		return blobkit.ErrInvalidID
	}

	now := time.Now().UTC()
	var (
		res sql.Result
		err error
	)
	if status == blobkit.StateDeleted {
		res, err = s.db.ExecContext(ctx, s.qUpdateStatusDeleted, string(status), now, now, objectID)
	} else {
		res, err = s.db.ExecContext(ctx, s.qUpdateStatusOther, string(status), now, objectID)
	}

	if err != nil {
		return fmt.Errorf("sql update status: %w", err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return blobkit.ErrObjectNotFound
	}
	return nil
}

// UpdateMetadata replaces user-defined metadata attributes for an object.
func (s *Store) UpdateMetadata(ctx context.Context, objectID string, metadata map[string]string) error {
	if objectID == "" {
		return blobkit.ErrInvalidID
	}

	metaJSON, err := encodeMetadataJSON(metadata)
	if err != nil {
		return fmt.Errorf("marshal metadata: %w", err)
	}

	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, s.qUpdateMetadata, metaJSON, now, objectID)
	if err != nil {
		return fmt.Errorf("sql update metadata: %w", err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return blobkit.ErrObjectNotFound
	}
	return nil
}

// UpdateFilename updates client-facing presentation filename.
func (s *Store) UpdateFilename(ctx context.Context, objectID string, newFilename string) error {
	if objectID == "" {
		return blobkit.ErrInvalidID
	}

	now := time.Now().UTC()
	res, err := s.db.ExecContext(ctx, s.qUpdateFilename, newFilename, now, objectID)
	if err != nil {
		return fmt.Errorf("sql update filename: %w", err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return blobkit.ErrObjectNotFound
	}
	return nil
}

// Delete marks an object record as soft-deleted.
func (s *Store) Delete(ctx context.Context, objectID string) error {
	return s.UpdateStatus(ctx, objectID, blobkit.StateDeleted)
}

// HardDelete permanently purges the object record from the database.
func (s *Store) HardDelete(ctx context.Context, objectID string) error {
	if objectID == "" {
		return blobkit.ErrInvalidID
	}

	res, err := s.db.ExecContext(ctx, s.qHardDelete, objectID)
	if err != nil {
		return fmt.Errorf("sql hard delete: %w", err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return blobkit.ErrObjectNotFound
	}
	return nil
}

const sqlBatchChunkSize = 500

func dedupeNonEmptyStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, item := range items {
		if item == "" {
			continue
		}
		if _, dup := seen[item]; dup {
			continue
		}
		seen[item] = struct{}{}
		out = append(out, item)
	}
	return out
}

// GetByIDsIncludingDeleted retrieves records for any matching object_id regardless of lifecycle status.
func (s *Store) GetByIDsIncludingDeleted(ctx context.Context, objectIDs []string) ([]blobkit.Record, error) {
	cleanIDs := dedupeNonEmptyStrings(objectIDs)
	if len(cleanIDs) == 0 {
		return nil, nil
	}

	out := make([]blobkit.Record, 0, len(cleanIDs))
	for start := 0; start < len(cleanIDs); start += sqlBatchChunkSize {
		end := start + sqlBatchChunkSize
		if end > len(cleanIDs) {
			end = len(cleanIDs)
		}
		chunk := cleanIDs[start:end]
		args := make([]any, len(chunk))
		for i, id := range chunk {
			args[i] = id
		}

		query := fmt.Sprintf(`SELECT %s FROM blobkit_records WHERE object_id IN (%s);`,
			recordSelectColumns, s.dialect.Placeholders(1, len(chunk)))
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("sql get by ids batch: %w", err)
		}
		for rows.Next() {
			rec, scanErr := s.scanRecord(rows)
			if scanErr != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("sql scan batch id record: %w", scanErr)
			}
			out = append(out, *rec)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// GetByKeys retrieves active (non-deleted) records matching any of the given storage keys.
func (s *Store) GetByKeys(ctx context.Context, keys []string) ([]blobkit.Record, error) {
	cleanKeys := dedupeNonEmptyStrings(keys)
	if len(cleanKeys) == 0 {
		return nil, nil
	}

	out := make([]blobkit.Record, 0, len(cleanKeys))
	for start := 0; start < len(cleanKeys); start += sqlBatchChunkSize {
		end := start + sqlBatchChunkSize
		if end > len(cleanKeys) {
			end = len(cleanKeys)
		}
		chunk := cleanKeys[start:end]
		args := make([]any, 0, len(chunk)+1)
		args = append(args, string(blobkit.StateDeleted))
		for _, k := range chunk {
			args = append(args, k)
		}

		query := fmt.Sprintf(`SELECT %s FROM blobkit_records WHERE status <> %s AND storage_key IN (%s);`,
			recordSelectColumns, s.dialect.Placeholder(1), s.dialect.Placeholders(2, len(chunk)))
		rows, err := s.db.QueryContext(ctx, query, args...)
		if err != nil {
			return nil, fmt.Errorf("sql get by keys batch: %w", err)
		}
		for rows.Next() {
			rec, scanErr := s.scanRecord(rows)
			if scanErr != nil {
				_ = rows.Close()
				return nil, fmt.Errorf("sql scan batch key record: %w", scanErr)
			}
			out = append(out, *rec)
		}
		if err := rows.Err(); err != nil {
			_ = rows.Close()
			return nil, err
		}
		_ = rows.Close()
	}
	return out, nil
}

// HardDeleteBatchConditionally hard-deletes rows in onlyNotCommittedIDs (guarding against
// concurrent Restore to COMMITTED) and committedIDs while enforcing legal_hold and retention_until locks.
func (s *Store) HardDeleteBatchConditionally(ctx context.Context, onlyNotCommittedIDs, committedIDs []string) (int64, error) {
	notCommitted := dedupeNonEmptyStrings(onlyNotCommittedIDs)
	committed := dedupeNonEmptyStrings(committedIDs)
	if len(notCommitted) == 0 && len(committed) == 0 {
		return 0, nil
	}

	now := time.Now().UTC()
	var totalDeleted int64

	runBatch := func(ids []string, guardNotCommitted bool) error {
		for start := 0; start < len(ids); start += sqlBatchChunkSize {
			end := start + sqlBatchChunkSize
			if end > len(ids) {
				end = len(ids)
			}
			chunk := ids[start:end]

			var (
				args      []any
				predicate string
			)
			if guardNotCommitted {
				args = make([]any, 0, len(chunk)+3)
				args = append(args, string(blobkit.StateCommitted), false, now)
				for _, id := range chunk {
					args = append(args, id)
				}
				predicate = fmt.Sprintf(
					`status <> %s AND legal_hold = %s AND (retention_until IS NULL OR retention_until <= %s) AND object_id IN (%s)`,
					s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholder(3), s.dialect.Placeholders(4, len(chunk)),
				)
			} else {
				args = make([]any, 0, len(chunk)+2)
				args = append(args, false, now)
				for _, id := range chunk {
					args = append(args, id)
				}
				predicate = fmt.Sprintf(
					`legal_hold = %s AND (retention_until IS NULL OR retention_until <= %s) AND object_id IN (%s)`,
					s.dialect.Placeholder(1), s.dialect.Placeholder(2), s.dialect.Placeholders(3, len(chunk)),
				)
			}

			query := `DELETE FROM blobkit_records WHERE ` + predicate + `;`
			res, err := s.db.ExecContext(ctx, query, args...)
			if err != nil {
				return fmt.Errorf("sql hard delete batch: %w", err)
			}
			n, _ := res.RowsAffected()
			totalDeleted += n
		}
		return nil
	}

	if err := runBatch(notCommitted, true); err != nil {
		return totalDeleted, err
	}
	if err := runBatch(committed, false); err != nil {
		return totalDeleted, err
	}
	return totalDeleted, nil
}

// FindCommittedAfter returns committed records ordered by object_id strictly after afterObjectID.
func (s *Store) FindCommittedAfter(ctx context.Context, afterObjectID string, limit int) ([]blobkit.Record, error) {
	if limit <= 0 {
		limit = 1000
	}

	rows, err := s.db.QueryContext(ctx, s.qFindCommittedAfter, string(blobkit.StateCommitted), afterObjectID, limit)
	if err != nil {
		return nil, fmt.Errorf("sql find committed after: %w", err)
	}
	defer rows.Close()

	var results []blobkit.Record
	for rows.Next() {
		rec, scanErr := s.scanRecord(rows)
		if scanErr != nil {
			return nil, fmt.Errorf("sql scan committed record: %w", scanErr)
		}
		results = append(results, *rec)
	}
	return results, rows.Err()
}

// FindExpired returns committed unlocked records whose scheduled ExpiresAt is on or before cutoff.
func (s *Store) FindExpired(ctx context.Context, before time.Time, limit int) ([]blobkit.Record, error) {
	return s.FindExpiredByProviders(ctx, before, nil, limit)
}

// FindExpiredByProviders returns committed unlocked records whose scheduled ExpiresAt is on or before
// cutoff, optionally scoped to the given provider names.
func (s *Store) FindExpiredByProviders(ctx context.Context, before time.Time, providers []string, limit int) ([]blobkit.Record, error) {
	if limit <= 0 {
		limit = 100
	}

	whereClauses := []string{
		fmt.Sprintf("status = %s", s.dialect.Placeholder(1)),
		"expires_at IS NOT NULL",
		fmt.Sprintf("expires_at <= %s", s.dialect.Placeholder(2)),
		fmt.Sprintf("legal_hold = %s", s.dialect.Placeholder(3)),
		fmt.Sprintf("(retention_until IS NULL OR retention_until <= %s)", s.dialect.Placeholder(4)),
	}
	args := []any{string(blobkit.StateCommitted), before, false, before}
	argIdx := 5

	if len(providers) > 0 {
		placeholders := make([]string, len(providers))
		for i, p := range providers {
			placeholders[i] = s.dialect.Placeholder(argIdx)
			args = append(args, p)
			argIdx++
		}
		whereClauses = append(whereClauses, fmt.Sprintf("provider IN (%s)", strings.Join(placeholders, ", ")))
	}

	query := fmt.Sprintf(`SELECT
		object_id, namespace, owner_id, storage_key, bucket, provider,
		mime_type, size, checksum_sha256, etag, original_filename,
		visibility, status, metadata, retention_until, expires_at,
		legal_hold, client_checksum, created_at, updated_at, deleted_at
	FROM blobkit_records
	WHERE %s
	ORDER BY expires_at ASC
	LIMIT %s;`, strings.Join(whereClauses, " AND "), s.dialect.Placeholder(argIdx))

	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("sql find expired: %w", err)
	}
	defer rows.Close()

	var results []blobkit.Record
	for rows.Next() {
		rec, err := s.scanRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("sql scan expired record: %w", err)
		}
		results = append(results, *rec)
	}

	return results, rows.Err()
}

// SaveSession persists or updates an upload session in the database.
func (s *Store) SaveSession(ctx context.Context, session *blobkit.UploadSession) error {
	if session == nil || session.ID == "" {
		return blobkit.ErrInvalidID
	}

	partsJSON, err := json.Marshal(session.Parts)
	if err != nil {
		return fmt.Errorf("marshal session parts: %w", err)
	}

	now := time.Now().UTC()
	createdAt := session.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}

	_, err = s.db.ExecContext(ctx, s.qSaveSession,
		session.ID,
		session.ObjectID,
		session.Key,
		session.Bucket,
		session.Provider,
		session.UploadID,
		session.PartSize,
		session.TotalSize,
		string(session.Status),
		string(partsJSON),
		session.ExpiresAt,
		createdAt,
	)
	if err != nil {
		return fmt.Errorf("sql save session: %w", err)
	}

	session.CreatedAt = createdAt
	return nil
}

// GetSession retrieves an active upload session by ID.
func (s *Store) GetSession(ctx context.Context, sessionID string) (*blobkit.UploadSession, error) {
	if sessionID == "" {
		return nil, blobkit.ErrInvalidID
	}

	row := s.db.QueryRowContext(ctx, s.qGetSession, sessionID)

	var (
		sess      blobkit.UploadSession
		partsJSON string
		status    string
	)

	err := row.Scan(
		&sess.ID,
		&sess.ObjectID,
		&sess.Key,
		&sess.Bucket,
		&sess.Provider,
		&sess.UploadID,
		&sess.PartSize,
		&sess.TotalSize,
		&status,
		&partsJSON,
		&sess.ExpiresAt,
		&sess.CreatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, blobkit.ErrSessionNotFound
		}
		return nil, fmt.Errorf("sql get session: %w", err)
	}

	sess.Status = blobkit.SessionState(status)
	if sess.Status == blobkit.SessionAborted {
		return nil, blobkit.ErrSessionNotFound
	}

	if partsJSON != "" {
		_ = json.Unmarshal([]byte(partsJSON), &sess.Parts)
	}

	return &sess, nil
}

// DeleteSession removes an upload session.
func (s *Store) DeleteSession(ctx context.Context, sessionID string) error {
	if sessionID == "" {
		return blobkit.ErrInvalidID
	}

	res, err := s.db.ExecContext(ctx, s.qDeleteSession, sessionID)
	if err != nil {
		return fmt.Errorf("sql delete session: %w", err)
	}
	affected, _ := res.RowsAffected()
	if affected == 0 {
		return blobkit.ErrSessionNotFound
	}
	return nil
}

// FindStaleSessionsForProviders returns stale active sessions scoped to providers.
// When providers is empty all providers are included; otherwise only listed providers
// (plus empty-provider sessions when includeEmptyProvider is true) are returned.
func (s *Store) FindStaleSessionsForProviders(ctx context.Context, before time.Time, providers []string, includeEmptyProvider bool, limit int) ([]blobkit.UploadSession, error) {
	if limit <= 0 {
		limit = 100
	}
	args := []any{string(blobkit.SessionActive), before}
	argIdx := 3
	where := fmt.Sprintf("status = %s AND expires_at <= %s", s.dialect.Placeholder(1), s.dialect.Placeholder(2))
	if len(providers) > 0 {
		placeholders := make([]string, 0, len(providers)+1)
		for _, p := range providers {
			placeholders = append(placeholders, s.dialect.Placeholder(argIdx))
			args = append(args, p)
			argIdx++
		}
		if includeEmptyProvider {
			placeholders = append(placeholders, s.dialect.Placeholder(argIdx))
			args = append(args, "")
			argIdx++
		}
		where += fmt.Sprintf(" AND provider IN (%s)", strings.Join(placeholders, ", "))
	}
	query := fmt.Sprintf(`SELECT
		session_id, object_id, storage_key, bucket, provider, upload_id,
		part_size, total_size, status, parts, expires_at, created_at
	FROM blobkit_sessions
	WHERE %s
	ORDER BY expires_at ASC
	LIMIT %s;`, where, s.dialect.Placeholder(argIdx))
	args = append(args, limit)
	rows, err := s.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("sql find stale sessions: %w", err)
	}
	defer rows.Close()
	return scanSessions(rows)
}

// FindStaleTerminalSessions returns committed/aborted session tombstones whose
// expiry is on or before cutoff.
func (s *Store) FindStaleTerminalSessions(ctx context.Context, before time.Time, limit int) ([]blobkit.UploadSession, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, s.qFindStaleTerminalSessions,
		string(blobkit.SessionCommitted), string(blobkit.SessionAborted), before, limit)
	if err != nil {
		return nil, fmt.Errorf("sql find stale terminal sessions: %w", err)
	}
	defer rows.Close()
	return scanSessions(rows)
}

// FindStaleSessions returns active sessions whose ExpiresAt is on or before cutoff.
func (s *Store) FindStaleSessions(ctx context.Context, before time.Time, limit int) ([]blobkit.UploadSession, error) {
	if limit <= 0 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, s.qFindStaleSessions, string(blobkit.SessionActive), before, limit)
	if err != nil {
		return nil, fmt.Errorf("sql find stale sessions: %w", err)
	}
	defer rows.Close()
	return scanSessions(rows)
}

func scanSessions(rows *sql.Rows) ([]blobkit.UploadSession, error) {
	var results []blobkit.UploadSession
	for rows.Next() {
		var (
			sess      blobkit.UploadSession
			partsJSON string
			status    string
		)
		err := rows.Scan(
			&sess.ID,
			&sess.ObjectID,
			&sess.Key,
			&sess.Bucket,
			&sess.Provider,
			&sess.UploadID,
			&sess.PartSize,
			&sess.TotalSize,
			&status,
			&partsJSON,
			&sess.ExpiresAt,
			&sess.CreatedAt,
		)
		if err != nil {
			return nil, fmt.Errorf("sql scan stale session: %w", err)
		}
		sess.Status = blobkit.SessionState(status)
		if partsJSON != "" {
			_ = json.Unmarshal([]byte(partsJSON), &sess.Parts)
		}
		results = append(results, sess)
	}
	return results, rows.Err()
}

type rowScanner interface {
	Scan(dest ...any) error
}

func (s *Store) scanRecord(scanner rowScanner) (*blobkit.Record, error) {
	var (
		rec        blobkit.Record
		visibility string
		status     string
		metaRaw    string
		retention  sql.NullTime
		expires    sql.NullTime
		deleted    sql.NullTime
	)

	err := scanner.Scan(
		&rec.ObjectID,
		&rec.Namespace,
		&rec.OwnerID,
		&rec.Key,
		&rec.Bucket,
		&rec.Provider,
		&rec.MIMEType,
		&rec.Size,
		&rec.ChecksumSHA256,
		&rec.ETag,
		&rec.OriginalFilename,
		&visibility,
		&status,
		&metaRaw,
		&retention,
		&expires,
		&rec.LegalHold,
		&rec.ClientChecksum,
		&rec.CreatedAt,
		&rec.UpdatedAt,
		&deleted,
	)
	if err != nil {
		return nil, err
	}

	rec.Visibility = blobkit.Visibility(visibility)
	rec.Status = blobkit.LifecycleState(status)

	if retention.Valid {
		rec.RetentionUntil = &retention.Time
	}
	if expires.Valid {
		rec.ExpiresAt = &expires.Time
	}
	if deleted.Valid {
		rec.DeletedAt = &deleted.Time
	}

	if metaRaw != "" && metaRaw != "{}" {
		var meta map[string]string
		if jsonErr := json.Unmarshal([]byte(metaRaw), &meta); jsonErr == nil {
			rec.Metadata = meta
		}
	}

	return &rec, nil
}
