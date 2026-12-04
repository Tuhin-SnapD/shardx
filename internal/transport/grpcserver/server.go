package grpcserver

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"

	shardv1 "github.com/Tuhin-SnapD/shardx/api/gen/shardx/v1"
	"github.com/Tuhin-SnapD/shardx/internal/index"
	"github.com/Tuhin-SnapD/shardx/internal/nodecontrol"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	maxReceiveMessage = 2 << 20
	maxSendMessage    = 128 << 20
)

type service struct {
	shardv1.UnimplementedShardServiceServer
	engine  *index.Engine
	shardID uint32
	role    *nodecontrol.Role
}

func New(engine *index.Engine, shardID uint32) (*grpc.Server, error) {
	return NewWithRole(engine, shardID, "primary")
}

func NewWithRole(engine *index.Engine, shardID uint32, role string) (*grpc.Server, error) {
	roleState, err := nodecontrol.NewRole(role)
	if err != nil {
		return nil, err
	}
	return NewWithRoleState(engine, shardID, roleState)
}

func NewWithRoleState(engine *index.Engine, shardID uint32, role *nodecontrol.Role) (*grpc.Server, error) {
	if engine == nil {
		return nil, fmt.Errorf("grpcserver: index engine is required")
	}
	if role == nil || (role.Get() != "primary" && role.Get() != "replica") {
		return nil, fmt.Errorf("grpcserver: role must be primary or replica")
	}
	server := grpc.NewServer(
		grpc.MaxRecvMsgSize(maxReceiveMessage),
		grpc.MaxSendMsgSize(maxSendMessage),
	)
	shardv1.RegisterShardServiceServer(server, &service{engine: engine, shardID: shardID, role: role})
	return server, nil
}

func (s *service) GetNodeInfo(context.Context, *shardv1.Empty) (*shardv1.NodeInfo, error) {
	return &shardv1.NodeInfo{ShardId: s.shardID}, nil
}

func (s *service) IndexDocument(ctx context.Context, request *shardv1.IndexDocumentRequest) (*shardv1.IndexDocumentResponse, error) {
	if s.role.Get() != "primary" {
		return nil, status.Error(codes.PermissionDenied, "replica writes must use the replication API")
	}
	if request.GetDocument() == nil {
		return nil, status.Error(codes.InvalidArgument, "document is required")
	}
	document := fromProtoDocument(request.GetDocument())
	term, err := requestTerm(ctx)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.engine.IndexAtTerm(ctx, document, term); err != nil {
		return nil, toStatusError(err)
	}
	return &shardv1.IndexDocumentResponse{Generation: s.engine.Stats().Generation}, nil
}

func (s *service) DeleteDocument(ctx context.Context, request *shardv1.DeleteDocumentRequest) (*shardv1.Empty, error) {
	if s.role.Get() != "primary" {
		return nil, status.Error(codes.PermissionDenied, "replica writes must use the replication API")
	}
	term, err := requestTerm(ctx)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if err := s.engine.DeleteAtTerm(ctx, request.GetDocumentId(), term); err != nil {
		return nil, toStatusError(err)
	}
	return &shardv1.Empty{}, nil
}

func requestTerm(ctx context.Context) (uint64, error) {
	values := metadata.ValueFromIncomingContext(ctx, "x-shardx-term")
	if len(values) == 0 {
		return 0, nil
	}
	if len(values) != 1 {
		return 0, fmt.Errorf("coordinator term must be provided once")
	}
	term, err := strconv.ParseUint(values[0], 10, 64)
	if err != nil || term == 0 {
		return 0, fmt.Errorf("coordinator term must be a positive integer")
	}
	return term, nil
}

func (s *service) GetDocument(ctx context.Context, request *shardv1.GetDocumentRequest) (*shardv1.Document, error) {
	document, err := s.engine.GetDocument(ctx, request.GetDocumentId())
	if err != nil {
		return nil, toStatusError(err)
	}
	return toProtoDocument(document), nil
}

func (s *service) GetStats(ctx context.Context, _ *shardv1.Empty) (*shardv1.ShardStats, error) {
	stats, err := s.engine.GetStats(ctx)
	if err != nil {
		return nil, toStatusError(err)
	}
	return &shardv1.ShardStats{
		ShardId:    s.shardID,
		Documents:  stats.Documents,
		Terms:      stats.Terms,
		Generation: stats.Generation,
	}, nil
}

func (s *service) GetSearchStats(ctx context.Context, request *shardv1.SearchStatsRequest) (*shardv1.SearchStatsResponse, error) {
	stats, err := s.engine.SearchStats(ctx, request.GetQuery())
	if err != nil {
		return nil, toStatusError(err)
	}
	terms := make([]string, 0, len(stats.DocumentFrequencies))
	for term := range stats.DocumentFrequencies {
		terms = append(terms, term)
	}
	sort.Strings(terms)
	response := &shardv1.SearchStatsResponse{
		ShardId:    s.shardID,
		Documents:  stats.Documents,
		Terms:      stats.Terms,
		Generation: stats.Generation,
	}
	for _, term := range terms {
		response.DocumentFrequencies = append(response.DocumentFrequencies, &shardv1.TermDocumentFrequency{
			Term:      term,
			Documents: stats.DocumentFrequencies[term],
		})
	}
	return response, nil
}

func (s *service) SearchShard(ctx context.Context, request *shardv1.SearchShardRequest) (*shardv1.SearchShardResponse, error) {
	if request.GetCorpus() == nil {
		return nil, status.Error(codes.InvalidArgument, "global search statistics are required")
	}
	corpus := request.GetCorpus()
	globalStats := index.SearchCorpusStats{
		Documents:           corpus.GetDocuments(),
		Terms:               corpus.GetTerms(),
		DocumentFrequencies: corpus.GetDocumentFrequencies(),
	}
	hits, err := s.engine.SearchWithStats(ctx, request.GetQuery(), int(request.GetLimit()), globalStats, request.GetExpectedGeneration())
	if err != nil {
		return nil, toStatusError(err)
	}
	response := &shardv1.SearchShardResponse{ShardId: s.shardID, Generation: request.GetExpectedGeneration()}
	for _, hit := range hits {
		response.Hits = append(response.Hits, &shardv1.SearchHit{Document: toProtoDocument(hit.Document), Score: hit.Score})
	}
	return response, nil
}

func toStatusError(err error) error {
	switch {
	case errors.Is(err, index.ErrDocumentNotFound):
		return status.Error(codes.NotFound, err.Error())
	case errors.Is(err, index.ErrInvalidDocument), errors.Is(err, index.ErrInvalidQuery):
		return status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, index.ErrStaleSnapshot):
		return status.Error(codes.Aborted, err.Error())
	case errors.Is(err, index.ErrStaleTerm):
		return status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, context.Canceled):
		return status.Error(codes.Canceled, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return status.Error(codes.DeadlineExceeded, err.Error())
	default:
		return status.Error(codes.Internal, err.Error())
	}
}

func fromProtoDocument(document *shardv1.Document) index.Document {
	return index.Document{ID: document.GetId(), Title: document.GetTitle(), Content: document.GetContent()}
}

func toProtoDocument(document index.Document) *shardv1.Document {
	return &shardv1.Document{Id: document.ID, Title: document.Title, Content: document.Content}
}
