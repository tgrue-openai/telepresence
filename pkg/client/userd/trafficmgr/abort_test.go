package trafficmgr

import (
	"context"
	"runtime"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/emptypb"

	rpc "github.com/telepresenceio/telepresence/rpc/v2/connector"
	"github.com/telepresenceio/telepresence/rpc/v2/manager"
	"github.com/telepresenceio/telepresence/v2/pkg/client"
)

type abortRecorder struct {
	manager.ManagerClient
	requests []*manager.AbortInterceptRequest
	err      error
}

func (r *abortRecorder) AbortIntercept(ctx context.Context, req *manager.AbortInterceptRequest, _ ...grpc.CallOption) (*emptypb.Empty, error) {
	deadline, ok := ctx.Deadline()
	if !ok || ctx.Err() != nil || time.Until(deadline) > 5*time.Second {
		return nil, status.Error(codes.DeadlineExceeded, "cleanup needs an independent bounded context")
	}
	r.requests = append(r.requests, req)
	return &emptypb.Empty{}, r.err
}

// A live cluster cannot deterministically drop just the creating client's watch update.
func TestAbortGenerationWithoutWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	mc := &abortRecorder{}
	owner := &manager.SessionInfo{SessionId: "one"}
	created := &manager.InterceptInfo{ClientSession: owner, Id: "one:api", Spec: &manager.InterceptSpec{Name: "api"}, Generation: "first"}
	require.NoError(t, abortGeneration(ctx, mc, owner, created))
	require.Len(t, mc.requests, 1)
	require.Equal(t, "first", mc.requests[0].Generation)
	require.Same(t, owner, mc.requests[0].Session)
	require.Equal(t, "api", mc.requests[0].Name)
	require.Error(t, abortGeneration(ctx, mc, &manager.SessionInfo{SessionId: "other"}, created))
	require.Len(t, mc.requests, 1)
	// An old manager must never receive a second, unconditional remove.
	mc.err = status.Error(codes.Unimplemented, "unsupported")
	require.Equal(t, codes.Unimplemented, status.Code(abortGeneration(ctx, mc, owner, created)))
	require.Len(t, mc.requests, 2)
}

type missedWatchManager struct {
	manager.UnimplementedManagerServer
	aborted  chan *manager.AbortInterceptRequest
	creating chan struct{}
}

func (*missedWatchManager) GetQuicTunnelEndpoint(context.Context, *manager.SessionInfo) (*manager.QuicTunnelEndpoint, error) {
	return &manager.QuicTunnelEndpoint{Enabled: true}, nil
}

func (*missedWatchManager) PrepareIntercept(context.Context, *manager.CreateInterceptRequest) (*manager.PreparedIntercept, error) {
	return &manager.PreparedIntercept{ContainerPort: 8080, Protocol: "TCP"}, nil
}

func (m *missedWatchManager) CreateIntercept(_ context.Context, r *manager.CreateInterceptRequest) (*manager.InterceptInfo, error) {
	if m.creating != nil {
		close(m.creating)
	}
	return &manager.InterceptInfo{ClientSession: r.Session, Spec: r.InterceptSpec, Id: r.Session.SessionId + ":" + r.InterceptSpec.Name, Generation: "original"}, nil
}

func (m *missedWatchManager) AbortIntercept(_ context.Context, r *manager.AbortInterceptRequest) (*emptypb.Empty, error) {
	m.aborted <- r
	return &emptypb.Empty{}, nil
}

func newAbortSession(t *testing.T, m *missedWatchManager, timeout time.Duration) (*session, *rpc.CreateInterceptRequest) {
	t.Helper()
	s := newIngestTestSession(t, dialTestManager(t, m))
	cfg := client.GetDefaultConfig()
	cfg.Cluster().ManagerAddress = "tls://traffic-manager.example.com:8443"
	cfg.Intercept().MountsRoot = t.TempDir()
	cfg.Timeouts().PrivateIntercept = timeout
	s.Context = client.WithConfig(s.Context, cfg)
	s.SetMappedNamespaces([]string{"default"})
	s.interceptWaiters = make(map[string]*awaitIntercept)
	s.workloads = map[string]map[workloadInfoKey]workloadInfo{"default": {}}
	req := &rpc.CreateInterceptRequest{
		Spec: &manager.InterceptSpec{Name: "api", Agent: "api", TargetHost: "127.0.0.1", TargetPort: 8080},
	}
	if runtime.GOOS != "windows" {
		req.MountPoint = "true"
	}
	return s, req
}

// Exercise the actual create, timeout and deferred cleanup over an in-memory
// gRPC transport, with no watch update delivered to the user daemon.
func TestAddInterceptMissedWatch(t *testing.T) {
	m := &missedWatchManager{aborted: make(chan *manager.AbortInterceptRequest, 2)}
	s, req := newAbortSession(t, m, 400*time.Millisecond)
	_, err := s.AddIntercept(s, req)
	require.ErrorContains(t, err, "failed to establish intercept")
	require.Empty(t, s.interceptWaiters)
	require.Empty(t, s.currentIntercepts)
	require.Len(t, m.aborted, 1)
	r := <-m.aborted
	require.Equal(t, "original", r.Generation)
	require.Equal(t, "api", r.Name)
	require.Equal(t, "test-session", r.Session.SessionId)
	if runtime.GOOS != "windows" {
		require.NotEqual(t, "true", req.MountPoint)
		require.NoDirExists(t, req.MountPoint)
	}
}

// The watch and create response can arrive in either order. A cluster cannot
// deliver a chosen replacement while the original waiter still owns a mount.
func TestAddInterceptReplacementSnapshot(t *testing.T) {
	m := &missedWatchManager{aborted: make(chan *manager.AbortInterceptRequest, 1), creating: make(chan struct{})}
	s, req := newAbortSession(t, m, 700*time.Millisecond)
	req.LocalMountPort = 7777
	done := make(chan error, 1)
	go func() {
		_, err := s.AddIntercept(s, req)
		done <- err
	}()
	select {
	case <-m.creating:
	case err := <-done:
		t.Fatalf("creation ended before acknowledgement: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("no create request")
	}
	replacement := &manager.InterceptInfo{
		Id: "test-session:api", Spec: &manager.InterceptSpec{Name: "api"}, Generation: "new",
	}
	s.setCurrentIntercepts([]*manager.InterceptInfo{replacement})
	ic := s.currentIntercepts[replacement.Id]
	require.Error(t, <-done)
	require.Len(t, m.aborted, 1)
	require.Equal(t, "original", (<-m.aborted).Generation)
	require.Empty(t, ic.ClientMountPoint)
	require.False(t, ic.ownsMountPoint.Load())
	require.Zero(t, ic.localMountPort)
	if runtime.GOOS != "windows" {
		require.NoDirExists(t, req.MountPoint)
	}
}

// A live watch cannot be paused at the receipt boundary or forced to skip
// the intermediate deletion when a name is reused.
func TestWaiterGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newWorkloadSnapshotTestSession(t, map[string]*intercept{})
		s.Context = client.WithConfig(s.Context, client.GetDefaultConfig())
		const id = "one:api"
		aw := &awaitIntercept{id: id, creating: make(chan struct{}), mountPoint: "/mount", mountPort: 7777}
		s.interceptWaiters = map[string]*awaitIntercept{"api": aw}
		snapshot := func(generation string) {
			s.setCurrentIntercepts([]*manager.InterceptInfo{{
				Id: id, Spec: &manager.InterceptSpec{Name: "api"}, Generation: generation,
			}})
		}
		go snapshot("original")
		synctest.Wait()
		s.currentInterceptsLock.Lock()
		early := len(s.currentIntercepts)
		aw.generation = "original"
		close(aw.creating)
		aw.creating = nil
		s.currentInterceptsLock.Unlock()
		require.Zero(t, early)
		synctest.Wait()
		ic := s.currentIntercepts[id]
		require.Equal(t, "/mount", ic.ClientMountPoint)
		snapshot("original")
		require.Same(t, ic, s.currentIntercepts[id])
		snapshot("replacement")
		replacement := s.currentIntercepts[id]
		require.NotSame(t, ic, replacement)
		require.ErrorIs(t, ic.ctx.Err(), context.Canceled)
		require.Empty(t, replacement.ClientMountPoint)
		require.Zero(t, replacement.localMountPort)
		s.currentInterceptsLock.Lock()
		waiter := s.pendingWaiter(replacement.InterceptInfo)
		s.currentInterceptsLock.Unlock()
		require.Nil(t, waiter)
		s.setCurrentIntercepts(nil)
	})
}
