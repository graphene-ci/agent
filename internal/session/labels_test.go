package session

import (
	"context"
	"log/slog"
	"net"
	"testing"
	"time"

	collogspb "go.opentelemetry.io/proto/otlp/collector/logs/v1"
	commonpb "go.opentelemetry.io/proto/otlp/common/v1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/graphene-ci/agent/internal/config"
	"github.com/graphene-ci/agent/pkg/host"
	agentpb "github.com/graphene-ci/agent/pkg/proto/agent/v1"
)

// labelledDoor acks a session with the record's labels and keeps the log
// batches the agent ships.
type labelledDoor struct {
	agentpb.UnimplementedAgentAPIServer
	collogspb.UnimplementedLogsServiceServer
	batches chan *collogspb.ExportLogsServiceRequest
}

func (d *labelledDoor) Session(stream grpc.BidiStreamingServer[agentpb.SessionRequest, agentpb.SessionResponse]) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&agentpb.SessionResponse{Body: &agentpb.SessionResponse_HelloAck{
		HelloAck: &agentpb.HelloAck{HeartbeatSeconds: 1, Labels: map[string]string{"role": "db"}},
	}}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (d *labelledDoor) Export(_ context.Context, req *collogspb.ExportLogsServiceRequest) (*collogspb.ExportLogsServiceResponse, error) {
	d.batches <- req
	return &collogspb.ExportLogsServiceResponse{}, nil
}

// The labels the server names at the start of a session ride on both
// things the agent ships itself: its own log and a container's output.
func TestTheRecordsLabelsRideOnTheAgentsTelemetry(t *testing.T) {
	t.Parallel()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	door := &labelledDoor{batches: make(chan *collogspb.ExportLogsServiceRequest, 16)}
	agentpb.RegisterAgentAPIServer(srv, door)
	collogspb.RegisterLogsServiceServer(srv, door)
	go func() { _ = srv.Serve(lis) }()
	defer srv.Stop()

	store, err := OpenStore(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	ship := NewObsShip("edge-1")
	log := slog.New(NewObsHandler(slog.NewTextHandler(discard{}, nil), ship))
	cfg := config.Config{AgentId: "edge-1", Server: lis.Addr().String(), Token: "t", Insecure: true, ReconnectMin: time.Second, ReconnectMax: time.Second}
	s := New(cfg, &fakeRuntime{}, store, "test", log, ship, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	go func() { _ = s.Run(ctx) }()

	// label waits for a batch of the stream and reads the role off it.
	label := func(stream string) {
		t.Helper()
		for {
			select {
			case req := <-door.batches:
				rl := req.GetResourceLogs()[0]
				if attr(rl.GetScopeLogs()[0].GetLogRecords()[0].GetAttributes(), "stream") != stream {
					continue
				}
				if got := attr(rl.GetResource().GetAttributes(), "graphene.label.role"); got != "db" {
					t.Fatalf("%s: graphene.label.role = %q, want db", stream, got)
				}
				return
			case <-ctx.Done():
				t.Fatalf("no batch of %q arrived", stream)
			}
		}
	}
	label("agent")

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	if err := s.tail.export(ctx, collogspb.NewLogsServiceClient(conn), host.RunContainer{AgentId: "edge-1", RunId: "r-1"}, []string{"line"}); err != nil {
		t.Fatal(err)
	}
	label("container")
}

func attr(attrs []*commonpb.KeyValue, key string) string {
	for _, kv := range attrs {
		if kv.GetKey() == key {
			return kv.GetValue().GetStringValue()
		}
	}
	return ""
}
