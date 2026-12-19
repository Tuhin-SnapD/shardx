package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/Tuhin-SnapD/shardx/internal/cluster"
	"github.com/Tuhin-SnapD/shardx/internal/coordination"
	"github.com/Tuhin-SnapD/shardx/internal/index"
)

const maxRequestBody = 1<<20 + 512

type Handler struct {
	backend Backend
	logger  *slog.Logger
}

type Backend interface {
	Index(context.Context, index.Document) error
	GetDocument(context.Context, string) (index.Document, error)
	Delete(context.Context, string) error
	Search(context.Context, string, int) ([]index.SearchHit, error)
	GetStats(context.Context) (index.Stats, error)
}

type searchResponse struct {
	Hits []index.SearchHit `json:"hits"`
}

type healthResponse struct {
	Status string      `json:"status"`
	Stats  index.Stats `json:"index"`
}

type clusterOverview interface {
	GetShardStats(context.Context) ([]cluster.ShardStats, error)
}

type clusterResponse struct {
	Shards       []cluster.ShardStats `json:"shards"`
	Coordination coordination.Status  `json:"coordination"`
}

type errorResponse struct {
	Error string `json:"error"`
}

func New(backend Backend, logger *slog.Logger) http.Handler {
	if logger == nil {
		logger = slog.Default()
	}
	handler := &Handler{backend: backend, logger: logger}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", handler.health)
	mux.HandleFunc("GET /v1/cluster", handler.cluster)
	mux.HandleFunc("POST /v1/cluster/promote", handler.promoteReplica)
	mux.HandleFunc("GET /v1/documents/{id}", handler.getDocument)
	mux.HandleFunc("PUT /v1/documents/{id}", handler.putDocument)
	mux.HandleFunc("DELETE /v1/documents/{id}", handler.deleteDocument)
	mux.HandleFunc("GET /v1/search", handler.search)
	return mux
}

func (h *Handler) cluster(w http.ResponseWriter, request *http.Request) {
	backend, ok := h.backend.(clusterOverview)
	if !ok {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "cluster overview is not available"})
		return
	}
	shards, err := backend.GetShardStats(request.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	coordinationStatus := coordination.Status{Mode: "standalone", State: "active"}
	if source, ok := h.backend.(interface {
		CoordinationStatus(context.Context) coordination.Status
	}); ok {
		coordinationStatus = source.CoordinationStatus(request.Context())
	}
	writeJSON(w, http.StatusOK, clusterResponse{Shards: shards, Coordination: coordinationStatus})
}

func (h *Handler) promoteReplica(w http.ResponseWriter, request *http.Request) {
	backend, ok := h.backend.(interface {
		PromoteReplica(context.Context, uint32) error
	})
	if !ok {
		writeJSON(w, http.StatusNotImplemented, errorResponse{Error: "replica handoff is not available"})
		return
	}
	request.Body = http.MaxBytesReader(w, request.Body, 512)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	var body struct {
		ShardID *uint32 `json:"shard_id"`
	}
	if err := decoder.Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "invalid shard promotion request"})
		return
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "promotion request must contain one JSON value"})
		return
	}
	if body.ShardID == nil {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "shard_id is required"})
		return
	}
	if err := backend.PromoteReplica(request.Context(), *body.ShardID); err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "promoted", "shard_id": *body.ShardID})
}

func (h *Handler) health(w http.ResponseWriter, request *http.Request) {
	stats, err := h.backend.GetStats(request.Context())
	if err != nil {
		h.writeError(w, err)
		return
	}
	status := "ok"
	if backend, ok := h.backend.(clusterOverview); ok {
		shards, shardErr := backend.GetShardStats(request.Context())
		if shardErr != nil {
			h.writeError(w, shardErr)
			return
		}
		for _, shard := range shards {
			if !shard.PrimaryHealthy {
				status = "degraded"
			}
			for _, replica := range shard.Replicas {
				if !replica.Healthy {
					status = "degraded"
				}
			}
		}
	}
	writeJSON(w, http.StatusOK, healthResponse{Status: status, Stats: stats})
}

func (h *Handler) getDocument(w http.ResponseWriter, request *http.Request) {
	document, err := h.backend.GetDocument(request.Context(), request.PathValue("id"))
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, document)
}

func (h *Handler) putDocument(w http.ResponseWriter, request *http.Request) {
	var document index.Document
	if err := decodeDocument(w, request, &document); err != nil {
		status := http.StatusBadRequest
		message := "invalid JSON document"
		if IsRequestTooLarge(err) {
			status = http.StatusRequestEntityTooLarge
			message = "request body is too large"
		}
		writeJSON(w, status, errorResponse{Error: message})
		return
	}
	pathID := request.PathValue("id")
	if document.ID != "" && document.ID != pathID {
		writeJSON(w, http.StatusBadRequest, errorResponse{Error: "document id must match the URL"})
		return
	}
	document.ID = pathID
	if err := h.backend.Index(request.Context(), document); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) deleteDocument(w http.ResponseWriter, request *http.Request) {
	if err := h.backend.Delete(request.Context(), request.PathValue("id")); err != nil {
		h.writeError(w, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) search(w http.ResponseWriter, request *http.Request) {
	query := request.URL.Query().Get("q")
	limit := 0
	if value := request.URL.Query().Get("limit"); value != "" {
		parsed, err := strconv.Atoi(value)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, errorResponse{Error: "limit must be an integer"})
			return
		}
		limit = parsed
	}
	hits, err := h.backend.Search(request.Context(), query, limit)
	if err != nil {
		h.writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, searchResponse{Hits: hits})
}

func decodeDocument(w http.ResponseWriter, request *http.Request, destination *index.Document) error {
	request.Body = http.MaxBytesReader(w, request.Body, maxRequestBody)
	decoder := json.NewDecoder(request.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(destination); err != nil {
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

func (h *Handler) writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	message := "internal server error"
	switch {
	case errors.Is(err, index.ErrInvalidDocument), errors.Is(err, index.ErrInvalidQuery):
		status = http.StatusBadRequest
		message = err.Error()
	case errors.Is(err, index.ErrDocumentNotFound):
		status = http.StatusNotFound
		message = "document not found"
	case errors.Is(err, cluster.ErrShardUnavailable):
		status = http.StatusServiceUnavailable
		message = "one or more search shards are unavailable"
	case errors.Is(err, cluster.ErrReplicaUnavailable):
		status = http.StatusServiceUnavailable
		message = "replica did not acknowledge the write; the primary may have committed it"
	case errors.Is(err, cluster.ErrNotLeader):
		status = http.StatusServiceUnavailable
		message = "coordinator does not hold the active etcd leader lease"
	case errors.Is(err, cluster.ErrPromotionUnavailable):
		status = http.StatusConflict
		message = err.Error()
	case errors.Is(err, context.DeadlineExceeded):
		status = http.StatusRequestTimeout
		message = "request deadline exceeded"
	case errors.Is(err, context.Canceled):
		status = http.StatusRequestTimeout
		message = "request canceled"
	}
	if status == http.StatusInternalServerError {
		h.logger.Error("request failed", "error", err)
	}
	writeJSON(w, status, errorResponse{Error: message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	if status == http.StatusNoContent {
		return
	}
	if err := json.NewEncoder(w).Encode(value); err != nil {
		slog.Error("encode HTTP response", "error", err)
	}
}

func IsRequestTooLarge(err error) bool {
	var maxBytesError *http.MaxBytesError
	return errors.As(err, &maxBytesError)
}
