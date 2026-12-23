package remote

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/flight"
	"google.golang.org/grpc"

	"github.com/maltzsama/urutau/core"
	"github.com/maltzsama/urutau/dataplane"
	"github.com/maltzsama/urutau/internal/rowchange"
	"github.com/maltzsama/urutau/internal/transport"
	pb "github.com/maltzsama/urutau/internal/transport/pb/urutau/v1"
	"github.com/maltzsama/urutau/sink"
)

// failingWriter refuses every commit, as a sink does with a row it cannot
// represent.
type failingWriter struct{ cleanupWriter }

var errCommitRefused = errors.New("commit refused")

func (*failingWriter) Commit(context.Context, *dataplane.Batch) error { return errCommitRefused }

// steadyServer is a healthy coordinator: it assigns, delivers one batch, and
// keeps all three streams open for as long as the worker does.
type steadyServer struct {
	assigningServer
	flight.BaseFlightServer
	batch *flight.FlightData
}

func (s *steadyServer) Control(stream grpc.BidiStreamingServer[pb.WorkerMessage, pb.ControlMessage]) error {
	<-stream.Context().Done()
	return nil
}

func (s *steadyServer) DoGet(_ *flight.Ticket, stream flight.FlightService_DoGetServer) error {
	if err := stream.Send(s.batch); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

// A worker whose commit fails can deliver nothing more. With the coordinator
// healthy, no stream ends to tell it so: it must end by itself, with the
// commit's error, and not as a lost coordinator, which it would attach to
// again. It used to stay attached and silent, and the coordinator waited for
// its ack.
func TestRunRemoteEndsWhenAPipelineFails(t *testing.T) {
	ta := tableAssignment(t, "t1", false)
	schema := core.Schema{
		Columns:    []core.Column{{Name: "id", Type: core.ColumnType{Kind: core.KindInt64}}},
		PrimaryKey: []string{"id"},
	}
	body, meta, err := transport.EncodeBatch(
		[]rowchange.Change{{Op: rowchange.OpInsert, After: map[string]any{"id": int64(1)}, Position: "u:1-1"}},
		schema, &pb.BatchMeta{Table: "t1", HighPos: "u:1-1", BatchId: 1}, nil)
	if err != nil {
		t.Fatal(err)
	}

	cleanupSinkMu.Lock()
	cleanupSinkCur = &cleanupSink{writer: &failingWriter{}}
	cleanupSinkMu.Unlock()

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := &steadyServer{assigningServer: assigningServer{tables: []*pb.TableAssignment{ta}}, batch: &flight.FlightData{DataBody: body, AppMetadata: meta}}
	srv := grpc.NewServer()
	pb.RegisterUrutauControlServer(srv, server)
	flight.RegisterFlightServiceServer(srv, server)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(srv.Stop)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err = RunRemote(ctx, RemoteConfig{
		Coordinator: l.Addr().String(),
		Name:        "w-0",
		Sink:        sink.Config{Type: "remote-cleanup-test"},
		Logger:      slog.New(slog.DiscardHandler),
		MaxInterval: 50 * time.Millisecond,
	})
	if ctx.Err() != nil {
		t.Fatalf("the worker outlived its failed pipeline until the test's deadline: %v", err)
	}
	if err == nil || !strings.Contains(err.Error(), errCommitRefused.Error()) {
		t.Fatalf("RunRemote = %v, want the commit's error", err)
	}
	if errors.Is(err, ErrCoordinatorLost) {
		t.Fatalf("a failed pipeline is reported as a lost coordinator: %v", err)
	}
}
