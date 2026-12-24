package replicationapi

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"

	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/nodecontrol"
)

const maxSnapshotBytes = 128 << 20

type statusResponse struct {
	ShardID  uint32      `json:"shard_id"`
	Role     string      `json:"role"`
	Sequence uint64      `json:"sequence"`
	Stats    index.Stats `json:"stats"`
}

type mutationRequest struct {
	Sequence   uint64          `json:"sequence"`
	Term       uint64          `json:"term,omitempty"`
	Operation  string          `json:"operation"`
	Document   *index.Document `json:"document,omitempty"`
	DocumentID string          `json:"document_id,omitempty"`
}

type errorResponse struct {
	Error string `json:"error"`
}

// New exposes the loopback replication control API for one shard process.
func New(engine *index.Engine, shardID uint32, role string) http.Handler {
	roleState, err := nodecontrol.NewRole(role)
	if err != nil {
		panic(err)
	}
	return NewWithRoleState(engine, shardID, roleState)
}

func NewWithRoleState(engine *index.Engine, shardID uint32, role *nodecontrol.Role) http.Handler {
	mux := http.NewServeMux()
	handler := &handler{engine: engine, shardID: shardID, role: role}
	mux.HandleFunc("GET /internal/replication/status", handler.status)
	mux.HandleFunc("GET /internal/replication/snapshot", handler.exportSnapshot)
	mux.HandleFunc("PUT /internal/replication/snapshot", handler.installSnapshot)
	mux.HandleFunc("PUT /internal/replication/apply", handler.apply)
	mux.HandleFunc("PUT /internal/replication/fence", handler.fence)
	mux.HandleFunc("PUT /internal/replication/role", handler.setRole)
	return mux
}

type handler struct {
	engine  *index.Engine
	shardID uint32
	role    *nodecontrol.Role
}

func (h *handler) status(w http.ResponseWriter, r *http.Request) {
	stats, err := h.engine.GetStats(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{ShardID: h.shardID, Role: h.role.Get(), Sequence: stats.Generation, Stats: stats})
}

func (h *handler) exportSnapshot(w http.ResponseWriter, r *http.Request) {
	if h.role.Get() != "primary" {
		writeError(w, http.StatusForbidden, errors.New("only a primary can export a replication snapshot"))
		return
	}
	snapshot, err := h.engine.Snapshot(r.Context())
	if err != nil {
		writeError(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, http.StatusOK, snapshot)
}

func (h *handler) installSnapshot(w http.ResponseWriter, r *http.Request) {
	if h.role.Get() != "replica" {
		writeError(w, http.StatusForbidden, errors.New("only a replica can install a replication snapshot"))
		return
	}
	var request struct {
		Term     uint64         `json:"term"`
		Snapshot index.Snapshot `json:"snapshot"`
	}
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid replication snapshot"))
		return
	}
	if err := h.engine.InstallSnapshotAtTerm(r.Context(), request.Snapshot, request.Term); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{ShardID: h.shardID, Role: h.role.Get(), Sequence: h.engine.Stats().Generation, Stats: h.engine.Stats()})
}

func (h *handler) apply(w http.ResponseWriter, r *http.Request) {
	if h.role.Get() != "replica" {
		writeError(w, http.StatusForbidden, errors.New("only a replica accepts replicated writes"))
		return
	}
	var mutation mutationRequest
	if err := decodeJSON(w, r, &mutation); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("invalid replicated mutation"))
		return
	}
	if mutation.Sequence == 0 || (mutation.Operation == "index" && (mutation.Document == nil || mutation.DocumentID != "")) ||
		(mutation.Operation == "delete" && (mutation.Document != nil || mutation.DocumentID == "")) ||
		(mutation.Operation != "index" && mutation.Operation != "delete") {
		writeError(w, http.StatusBadRequest, errors.New("replicated mutation must contain a sequence and one valid operation"))
		return
	}
	if err := h.engine.ApplyReplicaMutationAtTerm(r.Context(), mutation.Sequence, mutation.Document, mutation.DocumentID, mutation.Term); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	stats := h.engine.Stats()
	writeJSON(w, http.StatusOK, statusResponse{ShardID: h.shardID, Role: h.role.Get(), Sequence: stats.Generation, Stats: stats})
}

func (h *handler) fence(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Term uint64 `json:"term"`
	}
	if err := decodeJSON(w, r, &request); err != nil || request.Term == 0 {
		writeError(w, http.StatusBadRequest, errors.New("positive fencing term is required"))
		return
	}
	if err := h.engine.FenceTerm(request.Term); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	stats := h.engine.Stats()
	writeJSON(w, http.StatusOK, statusResponse{ShardID: h.shardID, Role: h.role.Get(), Sequence: stats.Generation, Stats: stats})
}

func (h *handler) setRole(w http.ResponseWriter, r *http.Request) {
	var request struct {
		Role string `json:"role"`
		Term uint64 `json:"term"`
	}
	if err := decodeJSON(w, r, &request); err != nil {
		writeError(w, http.StatusBadRequest, errors.New("coordinator term and a valid role are required"))
		return
	}
	if request.Term == 0 {
		writeError(w, http.StatusBadRequest, errors.New("positive fencing term is required"))
		return
	}
	if err := h.engine.FenceTerm(request.Term); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	if err := h.engine.PersistNodeRole(request.Role); err != nil {
		writeError(w, http.StatusConflict, err)
		return
	}
	if err := h.role.Set(request.Role); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	stats := h.engine.Stats()
	writeJSON(w, http.StatusOK, statusResponse{ShardID: h.shardID, Role: h.role.Get(), Sequence: stats.Generation, Stats: stats})
}

func decodeJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	r.Body = http.MaxBytesReader(w, r.Body, maxSnapshotBytes)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		if err == nil {
			return errors.New("multiple JSON values")
		}
		return err
	}
	return nil
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}

func writeError(w http.ResponseWriter, status int, err error) {
	writeJSON(w, status, errorResponse{Error: err.Error()})
}
