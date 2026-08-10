package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/MicahParks/keyfunc/v3"
	_ "github.com/jackc/pgx/v5/stdlib"
)

// AlertView is the JSON representation returned from all alert endpoints.
type AlertView struct {
	ID             string     `json:"id"`
	OrganizationID string     `json:"organizationId"`
	TenantID       *string    `json:"tenantId"`
	UserID         string     `json:"userId"`
	TodoID         *string    `json:"todoId"`
	Title          string     `json:"title"`
	Message        string     `json:"message"`
	Status         string     `json:"status"`
	Priority       string     `json:"priority"`
	Category       *string    `json:"category"`
	Link           *string    `json:"link"`
	Data           *string    `json:"data"`
	Source         *string    `json:"source"`
	SourceRef      *string    `json:"sourceRef"`
	DedupeKey      *string    `json:"dedupeKey"`
	AcknowledgedAt *time.Time `json:"acknowledgedAt"`
	ClearedAt      *time.Time `json:"clearedAt"`
	CreatedAt      time.Time  `json:"createdAt"`
	UpdatedAt      time.Time  `json:"updatedAt"`
}

type app struct {
	store  *Store
	logBuf *LogBuffer
}

func main() {
	addr := env("BIND", "0.0.0.0") + ":" + env("PORT", "8106")
	jwksURL := env("IAM_JWKS_URL", "https://iam.byzantineapp.dev/.well-known/jwks.json")
	dbURL := env("DB_URL", "postgres://db:db@127.0.0.1:5439/alerts?sslmode=disable")

	logBuf := NewLogBuffer()
	teeStdLog(logBuf, "byz-alerts")

	db, err := sql.Open("pgx", dbURL)
	if err != nil {
		log.Fatalf("open db: %v", err)
	}
	db.SetMaxOpenConns(8)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(time.Hour)

	store := NewStore(db)
	ctx0 := context.Background()
	if err := store.init(ctx0); err != nil {
		log.Fatalf("db init: %v", err)
	}

	jwks, err := keyfunc.NewDefaultCtx(ctx0, []string{jwksURL})
	if err != nil {
		log.Fatalf("jwks: %v", err)
	}

	a := &app{store: store, logBuf: logBuf}

	mux := http.NewServeMux()
	j := func(h http.HandlerFunc) http.HandlerFunc { return withCORS(withJWT(jwks, h)) }

	// user-scoped alerts
	mux.HandleFunc("/api/v1/alerts", j(a.handleAlerts))
	mux.HandleFunc("/api/v1/alerts/", j(a.handleAlertItem))

	// tenant-scoped list
	mux.HandleFunc("/api/v1/tenants/", j(a.handleTenantAlerts))

	// ping
	mux.HandleFunc("/api/v1/alerts/ping", withCORS(a.handlePing))

	// admin
	mux.HandleFunc("/api/v1/admin/db", j(a.handleAdminDB))
	mux.HandleFunc("/api/v1/admin/db/", j(a.handleAdminDB))
	mux.HandleFunc("/api/v1/admin/logs", j(a.handleAdminLogs))

	// health
	mux.HandleFunc("/healthz", a.handleHealth)
	mux.HandleFunc("/actuator/health", a.handleHealth)

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	ctx, stop := signal.NotifyContext(ctx0, os.Interrupt, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("byz-alerts listening on %s", addr)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-ctx.Done()
	log.Println("shutting down")
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutCtx)
}

// ─── health ──────────────────────────────────────────────────────────────────

func (a *app) handleHealth(w http.ResponseWriter, r *http.Request) {
	n, err := a.store.CountActive(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "DOWN"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "UP", "activeAlerts": n})
}

func (a *app) handlePing(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"service": "byz-alerts", "status": "ok"})
}

// ─── /api/v1/alerts ───────────────────────────────────────────────────────────

func (a *app) handleAlerts(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		a.listUserAlerts(w, r)
	case http.MethodPost:
		a.createAlert(w, r)
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (a *app) listUserAlerts(w http.ResponseWriter, r *http.Request) {
	claims, _ := claimsFrom(r.Context())
	userID := claims.OwnerUserID()
	if userID == "" {
		writeProblem(w, http.StatusForbidden, "Forbidden", "user identity required")
		return
	}
	status := r.URL.Query().Get("status")
	alerts, err := a.store.ListUserAlerts(r.Context(), ListUserAlertsParams{
		OrganizationID: claims.OrganizationID,
		UserID:         userID,
		Status:         status,
	})
	if err != nil {
		log.Printf("list user alerts: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to list alerts")
		return
	}
	writeJSON(w, http.StatusOK, alerts)
}

func (a *app) createAlert(w http.ResponseWriter, r *http.Request) {
	claims, _ := claimsFrom(r.Context())

	var body struct {
		TenantID  string `json:"tenantId"`
		UserID    string `json:"userId"` // service tokens can specify a target user
		TodoID    string `json:"todoId"`
		Title     string `json:"title"`
		Message   string `json:"message"`
		Priority  string `json:"priority"`
		Category  string `json:"category"`
		Link      string `json:"link"`
		Data      string `json:"data"`
		Source    string `json:"source"`
		SourceRef string `json:"sourceRef"`
		DedupeKey string `json:"dedupeKey"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "invalid JSON")
		return
	}
	if strings.TrimSpace(body.Title) == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "title is required")
		return
	}
	if strings.TrimSpace(body.Message) == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "message is required")
		return
	}

	// User JWT: target self. Service token: require explicit userId in body.
	targetUser := claims.OwnerUserID()
	if body.UserID != "" {
		targetUser = body.UserID
	}
	if targetUser == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "userId is required for service tokens")
		return
	}

	tenantID := body.TenantID
	if tenantID == "" {
		tenantID = claims.TenantID
	}

	alert, err := a.store.CreateAlert(r.Context(), CreateAlertParams{
		OrganizationID: claims.OrganizationID,
		TenantID:       tenantID,
		UserID:         targetUser,
		TodoID:         body.TodoID,
		Title:          strings.TrimSpace(body.Title),
		Message:        strings.TrimSpace(body.Message),
		Priority:       body.Priority,
		Category:       body.Category,
		Link:           body.Link,
		Data:           body.Data,
		Source:         body.Source,
		SourceRef:      body.SourceRef,
		DedupeKey:      body.DedupeKey,
	})
	if err != nil {
		log.Printf("create alert: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to create alert")
		return
	}
	writeJSON(w, http.StatusCreated, alert)
}

// ─── /api/v1/alerts/{id}[/action] ────────────────────────────────────────────

func (a *app) handleAlertItem(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/alerts/")
	rest = strings.Trim(rest, "/")
	if rest == "" {
		writeProblem(w, http.StatusNotFound, "Not Found", "not found")
		return
	}
	parts := strings.SplitN(rest, "/", 2)
	id := parts[0]
	action := ""
	if len(parts) == 2 {
		action = parts[1]
	}

	switch action {
	case "":
		switch r.Method {
		case http.MethodGet:
			a.getAlert(w, r, id)
		case http.MethodPatch:
			a.updateAlert(w, r, id)
		case http.MethodDelete:
			a.deleteAlert(w, r, id)
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	case "acknowledge":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		a.acknowledgeAlert(w, r, id)
	case "clear":
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		a.clearAlert(w, r, id)
	default:
		writeProblem(w, http.StatusNotFound, "Not Found", "unknown action")
	}
}

func (a *app) getAlert(w http.ResponseWriter, r *http.Request, id string) {
	claims, _ := claimsFrom(r.Context())
	alert, err := a.store.GetAlert(r.Context(), id, claims.OrganizationID)
	if err == errNotFound {
		writeProblem(w, http.StatusNotFound, "Not Found", "alert not found")
		return
	}
	if err != nil {
		log.Printf("get alert: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to get alert")
		return
	}
	writeJSON(w, http.StatusOK, alert)
}

func (a *app) updateAlert(w http.ResponseWriter, r *http.Request, id string) {
	claims, _ := claimsFrom(r.Context())

	var body struct {
		Title     *string `json:"title"`
		Message   *string `json:"message"`
		Priority  *string `json:"priority"`
		Category  *string `json:"category"`
		Link      *string `json:"link"`
		Data      *string `json:"data"`
		Source    *string `json:"source"`
		SourceRef *string `json:"sourceRef"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "invalid JSON")
		return
	}
	if body.Priority != nil && !validAlertPriority(*body.Priority) {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "invalid priority; must be low|normal|high|critical")
		return
	}

	alert, err := a.store.UpdateAlert(r.Context(), UpdateAlertParams{
		ID:             id,
		OrganizationID: claims.OrganizationID,
		Title:          body.Title,
		Message:        body.Message,
		Priority:       body.Priority,
		Category:       body.Category,
		Link:           body.Link,
		Data:           body.Data,
		Source:         body.Source,
		SourceRef:      body.SourceRef,
	})
	if err == errNotFound {
		writeProblem(w, http.StatusNotFound, "Not Found", "alert not found")
		return
	}
	if err != nil {
		log.Printf("update alert: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to update alert")
		return
	}
	writeJSON(w, http.StatusOK, alert)
}

func (a *app) deleteAlert(w http.ResponseWriter, r *http.Request, id string) {
	claims, _ := claimsFrom(r.Context())
	if err := a.store.SoftDeleteAlert(r.Context(), id, claims.OrganizationID); err != nil {
		if err == errNotFound {
			writeProblem(w, http.StatusNotFound, "Not Found", "alert not found")
			return
		}
		log.Printf("delete alert: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to delete alert")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *app) acknowledgeAlert(w http.ResponseWriter, r *http.Request, id string) {
	claims, _ := claimsFrom(r.Context())
	alert, err := a.store.AcknowledgeAlert(r.Context(), id, claims.OrganizationID)
	if err == errNotFound {
		writeProblem(w, http.StatusNotFound, "Not Found", "alert not found")
		return
	}
	if err != nil {
		log.Printf("acknowledge alert: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to acknowledge alert")
		return
	}
	writeJSON(w, http.StatusOK, alert)
}

func (a *app) clearAlert(w http.ResponseWriter, r *http.Request, id string) {
	claims, _ := claimsFrom(r.Context())
	alert, err := a.store.ClearAlert(r.Context(), id, claims.OrganizationID)
	if err == errNotFound {
		writeProblem(w, http.StatusNotFound, "Not Found", "alert not found")
		return
	}
	if err != nil {
		log.Printf("clear alert: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to clear alert")
		return
	}
	writeJSON(w, http.StatusOK, alert)
}

// ─── /api/v1/tenants/{tenantId}/alerts ────────────────────────────────────────

func (a *app) handleTenantAlerts(w http.ResponseWriter, r *http.Request) {
	rest := strings.TrimPrefix(r.URL.Path, "/api/v1/tenants/")
	rest = strings.Trim(rest, "/")
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[1] != "alerts" {
		writeProblem(w, http.StatusNotFound, "Not Found", "not found")
		return
	}
	tenantID := parts[0]
	if tenantID == "" {
		writeProblem(w, http.StatusBadRequest, "Bad Request", "tenantId required")
		return
	}
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	claims, _ := claimsFrom(r.Context())
	status := r.URL.Query().Get("status")
	alerts, err := a.store.ListTenantAlerts(r.Context(), ListTenantAlertsParams{
		OrganizationID: claims.OrganizationID,
		TenantID:       tenantID,
		Status:         status,
	})
	if err != nil {
		log.Printf("list tenant alerts: %v", err)
		writeProblem(w, http.StatusInternalServerError, "Internal Server Error", "failed to list alerts")
		return
	}
	writeJSON(w, http.StatusOK, alerts)
}

// ─── admin logs ───────────────────────────────────────────────────────────────

func (a *app) handleAdminLogs(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	lines := 100
	if n, err := strconv.Atoi(r.URL.Query().Get("lines")); err == nil && n > 0 {
		lines = n
	}
	level := r.URL.Query().Get("level")
	writeJSON(w, http.StatusOK, a.logBuf.Tail(lines, level))
}

// ─── validation ───────────────────────────────────────────────────────────────

func validAlertPriority(s string) bool {
	switch s {
	case "low", "normal", "high", "critical":
		return true
	}
	return false
}
