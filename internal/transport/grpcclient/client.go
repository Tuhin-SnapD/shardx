package grpcclient

import (
	"context"
	"errors"
	"fmt"
	"time"

	shardv1 "github.com/Tuhin-SnapD/shardx/api/gen/shardx/v1"
	"github.com/Tuhin-SnapD/shardx/internal/index"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

const (
	maxReceiveMessage = 128 << 20
	shardRPCTimeout   = 5 * time.Second
)

type Client struct {
	connection *grpc.ClientConn
	service    shardv1.ShardServiceClient
	shardID    uint32
}

func Dial(ctx context.Context, address string, expectedShardID uint32) (*Client, error) {
	if address == "" {
		return nil, fmt.Errorf("grpcclient: address is required")
	}
	connection, err := grpc.NewClient(
		address,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(maxReceiveMessage)),
	)
	if err != nil {
		return nil, fmt.Errorf("grpcclient: create connection to %q: %w", address, err)
	}
	client := &Client{connection: connection, service: shardv1.NewShardServiceClient(connection), shardID: expectedShardID}
	info, err := client.service.GetNodeInfo(ctx, &shardv1.Empty{})
	if err != nil {
		_ = connection.Close()
		return nil, fmt.Errorf("grpcclient: connect to shard %d at %q: %w", expectedShardID, address, err)
	}
	if info.GetShardId() != expectedShardID {
		_ = connection.Close()
		return nil, fmt.Errorf("grpcclient: endpoint %q hosts shard %d, expected %d", address, info.GetShardId(), expectedShardID)
	}
	return client, nil
}

func (c *Client) ShardID() uint32 {
	return c.shardID
}

func (c *Client) Index(ctx context.Context, document index.Document) error {
	return c.IndexAtTerm(ctx, document, 0)
}

func (c *Client) IndexAtTerm(ctx context.Context, document index.Document, term uint64) error {
	rpcContext, cancel := c.rpcContext(ctx)
	defer cancel()
	if term > 0 {
		rpcContext = metadata.AppendToOutgoingContext(rpcContext, "x-shardx-term", fmt.Sprint(term))
	}
	_, err := c.service.IndexDocument(rpcContext, &shardv1.IndexDocumentRequest{Document: toProtoDocument(document)})
	return translateError(err)
}

func (c *Client) Delete(ctx context.Context, id string) error {
	return c.DeleteAtTerm(ctx, id, 0)
}

func (c *Client) DeleteAtTerm(ctx context.Context, id string, term uint64) error {
	rpcContext, cancel := c.rpcContext(ctx)
	defer cancel()
	if term > 0 {
		rpcContext = metadata.AppendToOutgoingContext(rpcContext, "x-shardx-term", fmt.Sprint(term))
	}
	_, err := c.service.DeleteDocument(rpcContext, &shardv1.DeleteDocumentRequest{DocumentId: id})
	return translateError(err)
}

func (c *Client) Get(ctx context.Context, id string) (index.Document, error) {
	rpcContext, cancel := c.rpcContext(ctx)
	defer cancel()
	document, err := c.service.GetDocument(rpcContext, &shardv1.GetDocumentRequest{DocumentId: id})
	if err != nil {
		return index.Document{}, translateError(err)
	}
	return fromProtoDocument(document), nil
}

func (c *Client) Stats(ctx context.Context) (index.Stats, error) {
	rpcContext, cancel := c.rpcContext(ctx)
	defer cancel()
	stats, err := c.service.GetStats(rpcContext, &shardv1.Empty{})
	if err != nil {
		return index.Stats{}, translateError(err)
	}
	if stats.GetShardId() != c.shardID {
		return index.Stats{}, fmt.Errorf("grpcclient: endpoint returned shard %d, expected %d", stats.GetShardId(), c.shardID)
	}
	return index.Stats{Documents: stats.GetDocuments(), Terms: stats.GetTerms(), Generation: stats.GetGeneration()}, nil
}

func (c *Client) SearchStats(ctx context.Context, query string) (index.SearchCorpusStats, error) {
	rpcContext, cancel := c.rpcContext(ctx)
	defer cancel()
	response, err := c.service.GetSearchStats(rpcContext, &shardv1.SearchStatsRequest{Query: query})
	if err != nil {
		return index.SearchCorpusStats{}, translateError(err)
	}
	if response.GetShardId() != c.shardID {
		return index.SearchCorpusStats{}, fmt.Errorf("grpcclient: endpoint returned shard %d, expected %d", response.GetShardId(), c.shardID)
	}
	stats := index.SearchCorpusStats{
		Documents:           response.GetDocuments(),
		Terms:               response.GetTerms(),
		Generation:          response.GetGeneration(),
		DocumentFrequencies: make(map[string]uint64, len(response.GetDocumentFrequencies())),
	}
	for _, term := range response.GetDocumentFrequencies() {
		stats.DocumentFrequencies[term.GetTerm()] = term.GetDocuments()
	}
	return stats, nil
}

func (c *Client) SearchWithStats(ctx context.Context, query string, limit int, corpus index.SearchCorpusStats, expectedGeneration uint64) ([]index.SearchHit, error) {
	rpcContext, cancel := c.rpcContext(ctx)
	defer cancel()
	global := &shardv1.SearchCorpusStats{
		Documents:           corpus.Documents,
		Terms:               corpus.Terms,
		DocumentFrequencies: corpus.DocumentFrequencies,
	}
	response, err := c.service.SearchShard(rpcContext, &shardv1.SearchShardRequest{
		Query:              query,
		Limit:              uint32(limit),
		ExpectedGeneration: expectedGeneration,
		Corpus:             global,
	})
	if err != nil {
		return nil, translateError(err)
	}
	if response.GetShardId() != c.shardID {
		return nil, fmt.Errorf("grpcclient: endpoint returned shard %d, expected %d", response.GetShardId(), c.shardID)
	}
	hits := make([]index.SearchHit, 0, len(response.GetHits()))
	for _, hit := range response.GetHits() {
		if hit.GetDocument() == nil {
			return nil, fmt.Errorf("grpcclient: shard %d returned a hit without a document", c.shardID)
		}
		hits = append(hits, index.SearchHit{Document: fromProtoDocument(hit.GetDocument()), Score: hit.GetScore()})
	}
	return hits, nil
}

func (c *Client) rpcContext(parent context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(parent, shardRPCTimeout)
}

func (c *Client) Close() error {
	return c.connection.Close()
}

func translateError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	switch status.Code(err) {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", index.ErrDocumentNotFound, status.Convert(err).Message())
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %s", index.ErrInvalidQuery, status.Convert(err).Message())
	case codes.Aborted:
		return index.ErrStaleSnapshot
	case codes.FailedPrecondition:
		return index.ErrStaleTerm
	default:
		return err
	}
}

func toProtoDocument(document index.Document) *shardv1.Document {
	return &shardv1.Document{Id: document.ID, Title: document.Title, Content: document.Content}
}

func fromProtoDocument(document *shardv1.Document) index.Document {
	return index.Document{ID: document.GetId(), Title: document.GetTitle(), Content: document.GetContent()}
}
