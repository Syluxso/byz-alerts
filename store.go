package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

var errNotFound = errors.New("not found")

const schema = "alerts"

const initSQL = `
CREATE SCHEMA IF NOT EXISTS alerts;

CREATE TABLE IF NOT EXISTS alerts.alerts (
    id                  UUID         PRIMARY KEY DEFAULT gen_random_uuid(),
    organization_id     UUID         NOT NULL,
    tenant_id           UUID         NULL,
    user_id             UUID         NOT NULL,
    todo_id             UUID         NULL,
    title               TEXT         NOT NULL,
    message             TEXT         NOT NULL,
    status              VARCHAR(32)  NOT NULL DEFAULT 'active',
    priority            VARCHAR(20)  NOT NULL DEFAULT 'normal',
    category            VARCHAR(64)  NULL,
    link                TEXT         NULL,
    data                JSONB        NULL,
    source              VARCHAR(100) NULL,
    source_ref          TEXT         NULL,
    dedupe_key          VARCHAR(128) NULL,
    acknowledged_at     TIMESTAMPTZ  NULL,
    cleared_at          TIMESTAMPTZ  NULL,
    deleted_at          TIMESTAMPTZ  NULL,
    created_at          TIMESTAMPTZ  NOT NULL DEFAULT now(),
    updated_at          TIMESTAMPTZ  NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_alerts_user_status
    ON alerts.alerts(organization_id, user_id, status)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_alerts_tenant_status
    ON alerts.alerts(organization_id, tenant_id, status)
    WHERE deleted_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_alerts_todo
    ON alerts.alerts(todo_id)
    WHERE todo_id IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_alerts_created
    ON alerts.alerts(organization_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_alerts_source
    ON alerts.alerts(organization_id, source);

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'uq_alerts_open_dedupe'
    ) THEN
        ALTER TABLE alerts.alerts
        ADD CONSTRAINT uq_alerts_open_dedupe
        UNIQUE (organization_id, user_id, COALESCE(dedupe_key, ''))
        WHERE status = 'active' AND deleted_at IS NULL;
    END IF;
END $$;
`

type Store struct {
	db *sql.DB
}

func NewStore(db *sql.DB) *Store {
	return &Store{db: db}
}

func (s *Store) init(ctx context.Context) error {
	_, err := s.db.ExecContext(ctx, initSQL)
	return err
}

func (s *Store) CountActive(ctx context.Context) (int64, error) {
	var n int64
	err := s.db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM alerts.alerts WHERE deleted_at IS NULL AND status = 'active'`,
	).Scan(&n)
	return n, err
}

// ─── row type ────────────────────────────────────────────────────────────────

type alertRow struct {
	id             string
	organizationID string
	tenantID       sql.NullString
	userID         string
	todoID         sql.NullString
	title          string
	message        string
	status         string
	priority       string
	category       sql.NullString
	link           sql.NullString
	data           sql.NullString
	source         sql.NullString
	sourceRef      sql.NullString
	dedupeKey      sql.NullString
	acknowledgedAt sql.NullTime
	clearedAt      sql.NullTime
	createdAt      time.Time
	updatedAt      time.Time
}

func (r alertRow) toView() AlertView {
	v := AlertView{
		ID:             r.id,
		OrganizationID: r.organizationID,
		UserID:         r.userID,
		Title:          r.title,
		Message:        r.message,
		Status:         r.status,
		Priority:       r.priority,
		CreatedAt:      r.createdAt,
		UpdatedAt:      r.updatedAt,
	}
	if r.tenantID.Valid {
		v.TenantID = &r.tenantID.String
	}
	if r.todoID.Valid {
		v.TodoID = &r.todoID.String
	}
	if r.category.Valid {
		v.Category = &r.category.String
	}
	if r.link.Valid {
		v.Link = &r.link.String
	}
	if r.data.Valid && r.data.String != "" {
		v.Data = &r.data.String
	}
	if r.source.Valid {
		v.Source = &r.source.String
	}
	if r.sourceRef.Valid {
		v.SourceRef = &r.sourceRef.String
	}
	if r.dedupeKey.Valid {
		v.DedupeKey = &r.dedupeKey.String
	}
	if r.acknowledgedAt.Valid {
		v.AcknowledgedAt = &r.acknowledgedAt.Time
	}
	if r.clearedAt.Valid {
		v.ClearedAt = &r.clearedAt.Time
	}
	return v
}

const selectCols = `
    id::text,
    organization_id::text,
    tenant_id::text,
    user_id::text,
    todo_id::text,
    title,
    message,
    status,
    priority,
    category,
    link,
    data::text,
    source,
    source_ref,
    dedupe_key,
    acknowledged_at,
    cleared_at,
    created_at,
    updated_at`

func scanAlert(s interface {
	Scan(...any) error
}) (alertRow, error) {
	var r alertRow
	return r, s.Scan(
		&r.id, &r.organizationID, &r.tenantID, &r.userID, &r.todoID,
		&r.title, &r.message, &r.status, &r.priority,
		&r.category, &r.link, &r.data,
		&r.source, &r.sourceRef, &r.dedupeKey,
		&r.acknowledgedAt, &r.clearedAt,
		&r.createdAt, &r.updatedAt,
	)
}

// ─── CRUD ────────────────────────────────────────────────────────────────────

type CreateAlertParams struct {
	OrganizationID string
	TenantID       string // optional
	UserID         string
	TodoID         string // optional
	Title          string
	Message        string
	Priority       string // default "normal"
	Category       string // optional
	Link           string // optional
	Data           string // raw JSON, optional
	Source         string // optional
	SourceRef      string // optional
	DedupeKey      string // optional
}

func (s *Store) CreateAlert(ctx context.Context, p CreateAlertParams) (AlertView, error) {
	if p.Priority == "" {
		p.Priority = "normal"
	}
	const q = `
INSERT INTO alerts.alerts
    (organization_id, tenant_id, user_id, todo_id, title, message, priority,
     category, link, data, source, source_ref, dedupe_key)
VALUES
    ($1::uuid, NULLIF($2,'')::uuid, $3::uuid, NULLIF($4,'')::uuid,
     $5, $6, $7,
     NULLIF($8,''), NULLIF($9,''), NULLIF($10,'')::jsonb,
     NULLIF($11,''), NULLIF($12,''), NULLIF($13,''))
RETURNING` + selectCols

	row := s.db.QueryRowContext(ctx, q,
		p.OrganizationID, p.TenantID, p.UserID, p.TodoID,
		p.Title, p.Message, p.Priority,
		p.Category, p.Link, p.Data,
		p.Source, p.SourceRef, p.DedupeKey,
	)
	r, err := scanAlert(row)
	if err != nil {
		return AlertView{}, err
	}
	return r.toView(), nil
}

func (s *Store) GetAlert(ctx context.Context, id, orgID string) (AlertView, error) {
	const q = `SELECT` + selectCols + `
FROM alerts.alerts
WHERE id = $1::uuid AND organization_id = $2::uuid AND deleted_at IS NULL`

	r, err := scanAlert(s.db.QueryRowContext(ctx, q, id, orgID))
	if errors.Is(err, sql.ErrNoRows) {
		return AlertView{}, errNotFound
	}
	if err != nil {
		return AlertView{}, err
	}
	return r.toView(), nil
}

type UpdateAlertParams struct {
	ID             string
	OrganizationID string
	Title          *string
	Message        *string
	Priority       *string
	Category       *string
	Link           *string
	Data           *string
	Source         *string
	SourceRef      *string
}

func (s *Store) UpdateAlert(ctx context.Context, p UpdateAlertParams) (AlertView, error) {
	setClauses := []string{"updated_at = now()"}
	args := []any{p.ID, p.OrganizationID}
	idx := 3

	addStrNN := func(col, val string) {
		setClauses = append(setClauses, fmt.Sprintf("%s = $%d", col, idx))
		args = append(args, val)
		idx++
	}
	addStrNull := func(col, val string) {
		setClauses = append(setClauses, fmt.Sprintf("%s = NULLIF($%d,'')", col, idx))
		args = append(args, val)
		idx++
	}

	if p.Title != nil {
		addStrNN("title", *p.Title)
	}
	if p.Message != nil {
		addStrNN("message", *p.Message)
	}
	if p.Priority != nil {
		addStrNN("priority", *p.Priority)
	}
	if p.Category != nil {
		addStrNull("category", *p.Category)
	}
	if p.Link != nil {
		addStrNull("link", *p.Link)
	}
	if p.Data != nil {
		setClauses = append(setClauses, fmt.Sprintf("data = NULLIF($%d,'')::jsonb", idx))
		args = append(args, *p.Data)
		idx++
	}
	if p.Source != nil {
		addStrNull("source", *p.Source)
	}
	if p.SourceRef != nil {
		addStrNull("source_ref", *p.SourceRef)
	}

	set := ""
	for i, c := range setClauses {
		if i > 0 {
			set += ", "
		}
		set += c
	}

	q := `UPDATE alerts.alerts SET ` + set + `
WHERE id = $1::uuid AND organization_id = $2::uuid AND deleted_at IS NULL
RETURNING` + selectCols

	r, err := scanAlert(s.db.QueryRowContext(ctx, q, args...))
	if errors.Is(err, sql.ErrNoRows) {
		return AlertView{}, errNotFound
	}
	if err != nil {
		return AlertView{}, err
	}
	return r.toView(), nil
}

// Acknowledge sets status=acknowledged and acknowledged_at=now().
func (s *Store) AcknowledgeAlert(ctx context.Context, id, orgID string) (AlertView, error) {
	const q = `UPDATE alerts.alerts
SET status = 'acknowledged', acknowledged_at = COALESCE(acknowledged_at, now()), updated_at = now()
WHERE id = $1::uuid AND organization_id = $2::uuid AND deleted_at IS NULL AND status != 'cleared'
RETURNING` + selectCols

	r, err := scanAlert(s.db.QueryRowContext(ctx, q, id, orgID))
	if errors.Is(err, sql.ErrNoRows) {
		return AlertView{}, errNotFound
	}
	if err != nil {
		return AlertView{}, err
	}
	return r.toView(), nil
}

// Clear sets status=cleared and cleared_at=now().
func (s *Store) ClearAlert(ctx context.Context, id, orgID string) (AlertView, error) {
	const q = `UPDATE alerts.alerts
SET status = 'cleared', cleared_at = COALESCE(cleared_at, now()), updated_at = now()
WHERE id = $1::uuid AND organization_id = $2::uuid AND deleted_at IS NULL
RETURNING` + selectCols

	r, err := scanAlert(s.db.QueryRowContext(ctx, q, id, orgID))
	if errors.Is(err, sql.ErrNoRows) {
		return AlertView{}, errNotFound
	}
	if err != nil {
		return AlertView{}, err
	}
	return r.toView(), nil
}

func (s *Store) SoftDeleteAlert(ctx context.Context, id, orgID string) error {
	res, err := s.db.ExecContext(ctx,
		`UPDATE alerts.alerts SET deleted_at = now(), updated_at = now()
         WHERE id = $1::uuid AND organization_id = $2::uuid AND deleted_at IS NULL`,
		id, orgID,
	)
	if err != nil {
		return err
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		return errNotFound
	}
	return nil
}

// ─── list queries ─────────────────────────────────────────────────────────────

type ListUserAlertsParams struct {
	OrganizationID string
	UserID         string
	Status         string // optional
}

func (s *Store) ListUserAlerts(ctx context.Context, p ListUserAlertsParams) ([]AlertView, error) {
	args := []any{p.OrganizationID, p.UserID}
	where := `WHERE organization_id = $1::uuid AND user_id = $2::uuid AND deleted_at IS NULL`
	if p.Status != "" {
		where += ` AND status = $3`
		args = append(args, p.Status)
	}
	q := `SELECT` + selectCols + `
FROM alerts.alerts
` + where + `
ORDER BY
    CASE priority WHEN 'critical' THEN 0 WHEN 'high' THEN 1 WHEN 'normal' THEN 2 ELSE 3 END,
    created_at DESC
LIMIT 200`
	return s.queryAlerts(ctx, q, args...)
}

type ListTenantAlertsParams struct {
	OrganizationID string
	TenantID       string
	Status         string // optional
}

func (s *Store) ListTenantAlerts(ctx context.Context, p ListTenantAlertsParams) ([]AlertView, error) {
	args := []any{p.OrganizationID, p.TenantID}
	where := `WHERE organization_id = $1::uuid AND tenant_id = $2::uuid AND deleted_at IS NULL`
	if p.Status != "" {
		where += ` AND status = $3`
		args = append(args, p.Status)
	}
	q := `SELECT` + selectCols + `
FROM alerts.alerts
` + where + `
ORDER BY
    CASE priority WHEN 'critical' THEN 0 WHEN 'high' THEN 1 WHEN 'normal' THEN 2 ELSE 3 END,
    created_at DESC
LIMIT 200`
	return s.queryAlerts(ctx, q, args...)
}

func (s *Store) queryAlerts(ctx context.Context, q string, args ...any) ([]AlertView, error) {
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]AlertView, 0)
	for rows.Next() {
		r, err := scanAlert(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, r.toView())
	}
	return out, rows.Err()
}
