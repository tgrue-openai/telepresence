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
	"github.com/telepresenceio/telepresence/rpc/v2/daemon"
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
	aborted       chan *manager.AbortInterceptRequest
	creating      chan struct{}
	beforeReceipt func()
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
	if m.beforeReceipt != nil {
		m.beforeReceipt()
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
	s.setCurrentIntercepts(newPodAccessTracker(), []*manager.InterceptInfo{replacement})
	require.Error(t, <-done)
	ic := s.currentIntercepts[replacement.Id]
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
		aw := &awaitIntercept{id: id, creating: true, mountPoint: "/mount", mountPort: 7777}
		s.interceptWaiters = map[string]*awaitIntercept{"api": aw}
		snapshot := func(generation string) {
			s.setCurrentIntercepts(newPodAccessTracker(), []*manager.InterceptInfo{{
				Id: id, Spec: &manager.InterceptSpec{Name: "api"}, Generation: generation,
			}})
		}
		snapshot("original")
		require.Empty(t, s.currentIntercepts)
		s.finishCreate("api", aw, &manager.InterceptInfo{Generation: "original"})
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
		s.setCurrentIntercepts(newPodAccessTracker(), nil)
	})
}

type receiptRoot struct{ fakeWaitForAgentIPClient }

func (*receiptRoot) SetInterceptTargets(context.Context, *daemon.SetInterceptTargetsRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

func (*receiptRoot) SetInterceptShortcuts(context.Context, *daemon.SetInterceptShortcutsRequest, ...grpc.CallOption) (*emptypb.Empty, error) {
	return &emptypb.Empty{}, nil
}

// A live cluster cannot hold one CreateIntercept receipt while delivering a
// watch snapshot containing another acknowledged intercept.
func TestIndependentCreateReceipts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newWorkloadSnapshotTestSession(t, map[string]*intercept{})
		ctx, cancel := context.WithCancel(s.Context)
		defer cancel()
		s.Context = client.WithConfig(ctx, client.GetDefaultConfig())
		s.rootDaemon = &receiptRoot{fakeWaitForAgentIPClient{rsp: &daemon.WaitForAgentIPResponse{}}}
		aCh, bCh := make(chan interceptResult, 1), make(chan interceptResult, 1)
		a := &awaitIntercept{id: "one:a", creating: true, waitCh: aCh}
		b := &awaitIntercept{id: "one:b", generation: "b1", waitCh: bCh}
		s.interceptWaiters = map[string]*awaitIntercept{"a": a, "b": b}
		active := func(name string) *manager.InterceptInfo {
			return &manager.InterceptInfo{
				Id: "one:" + name, Generation: name + "1", PodIp: "10.0.0.9",
				Disposition: manager.InterceptDispositionType_ACTIVE,
				Spec:        &manager.InterceptSpec{Name: name, Namespace: "ns", Agent: "echo", TargetHost: "127.0.0.1", TargetPort: 8080},
			}
		}
		first := active("a")
		pat := newPodAccessTracker()
		go s.handleInterceptSnapshot(pat, []*manager.InterceptInfo{first, active("b")})
		synctest.Wait()
		ready := len(bCh)
		require.Empty(t, aCh)
		s.finishCreate("a", a, first)
		synctest.Wait()
		require.Equal(t, 1, ready, "b must be delivered before a's receipt")
		br := <-bCh
		require.NoError(t, br.err)
		require.Equal(t, "b1", br.intercept.Generation)
		require.Len(t, aCh, 1)
		ar := <-aCh
		require.NoError(t, ar.err)
		require.Equal(t, "a1", ar.intercept.Generation)
		s.handleInterceptSnapshot(pat, nil)
	})
}

// A live watch cannot deterministically replace or delete an entry before
// the creating client receives its RPC response.
func TestDeferredInterceptUsesLatestSnapshot(t *testing.T) {
	for _, outcome := range []string{"removed", "replaced", "failed"} {
		t.Run(outcome, func(t *testing.T) {
			s := newWorkloadSnapshotTestSession(t, map[string]*intercept{})
			s.Context = client.WithConfig(s.Context, client.GetDefaultConfig())
			s.rootDaemon = &receiptRoot{fakeWaitForAgentIPClient{rsp: &daemon.WaitForAgentIPResponse{}}}
			aw := &awaitIntercept{id: "one:api", creating: true, mountPoint: "/mount", ownsMountPoint: true}
			s.interceptWaiters = map[string]*awaitIntercept{"api": aw}
			pat := newPodAccessTracker()
			entry := func(generation string) *manager.InterceptInfo {
				return &manager.InterceptInfo{
					Id: aw.id, Spec: &manager.InterceptSpec{Name: "api"}, Generation: generation,
					Disposition: manager.InterceptDispositionType_WAITING,
				}
			}
			receipt := entry("original")
			s.handleInterceptSnapshot(pat, []*manager.InterceptInfo{entry("original")})
			switch outcome {
			case "removed":
				s.handleInterceptSnapshot(pat, nil)
			case "replaced":
				s.handleInterceptSnapshot(pat, []*manager.InterceptInfo{entry("replacement")})
			case "failed":
				receipt = nil
			}
			s.finishCreate("api", aw, receipt)
			require.True(t, aw.ownsMountPoint)
			if outcome == "removed" {
				require.Empty(t, s.currentIntercepts)
				return
			}
			got := s.currentIntercepts[aw.id]
			require.NotNil(t, got)
			require.Empty(t, got.ClientMountPoint)
			require.False(t, got.ownsMountPoint.Load())
			if outcome == "replaced" {
				require.Equal(t, "replacement", got.Generation)
			} else {
				require.Empty(t, s.interceptWaiters)
			}
			s.handleInterceptSnapshot(pat, nil)
		})
	}
}

type stalledAccessRoot struct {
	receiptRoot
	started chan context.Context
	release chan struct{}
}

func (r *stalledAccessRoot) WaitForAgentIP(ctx context.Context, _ *daemon.WaitForAgentIPRequest, _ ...grpc.CallOption) (*daemon.WaitForAgentIPResponse, error) {
	// Simulate a transport that doesn't return promptly on cancellation.
	r.started <- ctx
	<-r.release
	return nil, status.Error(codes.Canceled, "agent access stopped")
}

// A cluster cannot deterministically hold agent access after the ACTIVE watch
// update has overtaken the create receipt. Rollback must not wait for access.
func TestAddInterceptEarlyActiveRollback(t *testing.T) {
	for _, mode := range []string{"cancel", "deadline"} {
		t.Run(mode, func(t *testing.T) {
			m := &missedWatchManager{aborted: make(chan *manager.AbortInterceptRequest, 2)}
			s, req := newAbortSession(t, m, 900*time.Millisecond)
			req.MountPoint = ""
			root := &stalledAccessRoot{started: make(chan context.Context, 1), release: make(chan struct{})}
			s.rootDaemon = root
			pat := newPodAccessTracker()
			m.beforeReceipt = func() {
				s.handleInterceptSnapshot(pat, []*manager.InterceptInfo{{
					Id: "test-session:api", Generation: "original", Disposition: manager.InterceptDispositionType_ACTIVE,
					PodIp: "10.0.0.9", Spec: &manager.InterceptSpec{Name: "api", Agent: "api", Namespace: "default", TargetHost: "127.0.0.1", TargetPort: 8080},
				}})
			}
			ctx, cancel := context.WithCancel(s)
			defer cancel()
			defer func() {
				close(root.release)
				s.handleInterceptSnapshot(pat, nil)
			}()
			done := make(chan error, 1)
			go func() {
				_, err := s.AddIntercept(ctx, req)
				done <- err
			}()
			var access context.Context
			select {
			case access = <-root.started:
			case err := <-done:
				t.Fatalf("create ended before agent access: %v", err)
			case <-time.After(5 * time.Second):
				t.Fatal("no agent access request")
			}
			if mode == "cancel" {
				cancel()
			}
			select {
			case err := <-done:
				require.ErrorContains(t, err, "failed to establish intercept")
			case <-time.After(2 * time.Second):
				t.Fatalf("create still blocked on agent access with %d aborts", len(m.aborted))
			}
			require.Len(t, m.aborted, 1)
			abort := <-m.aborted
			require.Equal(t, "original", abort.Generation)
			require.Equal(t, "test-session", abort.Session.SessionId)
			require.Equal(t, "api", abort.Name)
			require.Error(t, access.Err())
		})
	}
}

// A live watch cannot pause between queuing a deferred activation and
// acquiring the snapshot lock. Neither a withdrawn waiter nor a superseded
// snapshot may trigger a late access request.
func TestCancelledEarlyActivation(t *testing.T) {
	for _, mode := range []string{"withdrawn", "superseded"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s := newWorkloadSnapshotTestSession(t, map[string]*intercept{})
				s.Context = client.WithConfig(s.Context, client.GetDefaultConfig())
				root := &stalledAccessRoot{started: make(chan context.Context, 1), release: make(chan struct{})}
				close(root.release)
				s.rootDaemon = root
				pat := newPodAccessTracker()
				wait := make(chan interceptResult, 1)
				aw := &awaitIntercept{id: "one:api", creating: true, waitCh: wait}
				s.interceptWaiters = map[string]*awaitIntercept{"api": aw}
				ii := &manager.InterceptInfo{
					Id: aw.id, Generation: "first", Disposition: manager.InterceptDispositionType_ACTIVE,
					PodIp: "10.0.0.9", Spec: &manager.InterceptSpec{Name: "api", Agent: "api", Namespace: "default"},
				}
				s.handleInterceptSnapshot(pat, []*manager.InterceptInfo{ii})
				s.interceptSnapshotLock.Lock()
				s.finishCreate("api", aw, ii)
				if mode == "withdrawn" {
					s.currentInterceptsLock.Lock()
					delete(s.interceptWaiters, "api")
					close(wait)
					s.currentInterceptsLock.Unlock()
				} else {
					// A new snapshot can contain the very same wire pointer.
					s.setCurrentIntercepts(pat, []*manager.InterceptInfo{ii})
				}
				s.interceptSnapshotLock.Unlock()
				synctest.Wait()
				require.Empty(t, root.started)
				require.Empty(t, wait)
				s.handleInterceptSnapshot(pat, nil)
			})
		})
	}
}
