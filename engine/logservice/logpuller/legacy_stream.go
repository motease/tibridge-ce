// Copyright 2026 PingCAP, Inc.
// Modifications Copyright 2026 TenSafe, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// See the License for the specific language governing permissions and
// limitations under the License.

package logpuller

import (
	"context"
	"sync/atomic"

	"github.com/coreos/go-semver/semver"
	"github.com/pingcap/kvproto/pkg/cdcpb"
	"github.com/pingcap/log"
	cerror "github.com/pingcap/ticdc/pkg/errors"
	"github.com/pingcap/ticdc/pkg/security"
	"github.com/pingcap/ticdc/pkg/version"
	pd "github.com/tikv/pd/client"
	pdopt "github.com/tikv/pd/client/opt"
	"go.uber.org/zap"
	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"
	grpcstatus "google.golang.org/grpc/status"
)

// requestStream carries the requests of a region request worker to its
// store: region registrations, and deregistrations of subscriptions.
type requestStream interface {
	send(req *cdcpb.ChangeDataRequest) error
}

// send sends a request on the one EventFeedV2 stream of the store, which
// multiplexes the subscriptions by request ID.
func (c *ConnAndClient) send(req *cdcpb.ChangeDataRequest) error {
	return c.Client.Send(req)
}

// maxLegacyStreamsPerConn bounds the EventFeed streams of one connection,
// below the concurrent streams a TiKV serves on one (grpc-concurrent-stream,
// 1024 by default).
const maxLegacyStreamsPerConn = 512

// legacyStreams talks to a TiKV older than version.MinMultiplexTiKVVersion,
// which serves EventFeed without stream multiplexing: a region may be
// registered once on a stream, a batch of resolved timestamps names no
// request, and no request deregisters a subscription. Each subscription gets
// a stream of its own, which a deregistration closes, and the resolved
// timestamps of a stream are those of its subscription.
type legacyStreams struct {
	worker     *regionRequestWorker
	ctx        context.Context
	group      *errgroup.Group
	credential *security.Credential

	conns   []*legacyConn
	streams map[uint64]*legacyStream
}

type legacyConn struct {
	conn    *grpc.ClientConn
	streams int
}

type legacyStream struct {
	subID  uint64
	stream cdcpb.ChangeData_EventFeedClient
	cancel context.CancelFunc
	conn   *legacyConn
	// closed marks a stream its subscription deregistered, whose end is no
	// failure of the store.
	closed atomic.Bool
}

func newLegacyStreams(ctx context.Context, group *errgroup.Group, worker *regionRequestWorker) *legacyStreams {
	return &legacyStreams{
		worker: worker, ctx: ctx, group: group, credential: worker.upstream.credential,
		streams: map[uint64]*legacyStream{},
	}
}

// send registers a region on the stream of its subscription, opened on first
// use, or closes the stream of a deregistered subscription. It runs on the
// send loop of the worker alone.
func (l *legacyStreams) send(req *cdcpb.ChangeDataRequest) error {
	if req.GetDeregister() != nil {
		if st := l.streams[req.RequestId]; st != nil {
			st.closed.Store(true)
			st.cancel()
			st.conn.streams--
			delete(l.streams, req.RequestId)
		}
		return nil
	}
	st := l.streams[req.RequestId]
	if st == nil {
		var err error
		if st, err = l.open(req.RequestId); err != nil {
			return err
		}
	}
	return st.stream.Send(req)
}

func (l *legacyStreams) open(subID uint64) (*legacyStream, error) {
	var conn *legacyConn
	for _, c := range l.conns {
		if c.streams < maxLegacyStreamsPerConn {
			conn = c
			break
		}
	}
	if conn == nil {
		grpcConn, err := createGRPCConn(l.ctx, l.credential, l.worker.storeAddr)
		if err != nil {
			return nil, err
		}
		conn = &legacyConn{conn: grpcConn}
		l.conns = append(l.conns, conn)
	}
	ctx, cancel := context.WithCancel(l.ctx)
	stream, err := cdcpb.NewChangeDataClient(conn.conn).EventFeed(ctx)
	if err != nil {
		cancel()
		return nil, err
	}
	st := &legacyStream{subID: subID, stream: stream, cancel: cancel, conn: conn}
	conn.streams++
	l.streams[subID] = st
	l.group.Go(func() error { return l.receive(st) })
	return st, nil
}

// receive dispatches the events of the stream of one subscription.
func (l *legacyStreams) receive(st *legacyStream) error {
	w := l.worker
	for {
		changeEvent, err := st.stream.Recv()
		if err != nil {
			if st.closed.Load() || l.ctx.Err() != nil {
				return nil
			}
			log.Info("region request worker receive from legacy grpc stream failed",
				zap.Uint64("workerID", w.workerID),
				zap.Uint64("subscriptionID", st.subID),
				zap.String("addr", w.storeAddr),
				zap.String("code", grpcstatus.Code(err).String()),
				zap.Error(err))
			return normalizeStreamError(err)
		}
		if len(changeEvent.Events) > 0 {
			w.dispatchRegionChangeEvents(changeEvent.Events)
		}
		if resolved := changeEvent.ResolvedTs; resolved != nil {
			if resolved.RequestId == 0 {
				// the stream holds the regions of one subscription
				resolved.RequestId = st.subID
			}
			w.dispatchResolvedTsEvent(resolved)
		}
	}
}

// close ends every stream and connection.
func (l *legacyStreams) close() {
	for _, st := range l.streams {
		st.closed.Store(true)
		st.cancel()
	}
	for _, c := range l.conns {
		_ = c.conn.Close()
	}
}

// storeServesMultiplexing reports whether the TiKV at addr serves
// EventFeedV2 with stream multiplexing (version.MinMultiplexTiKVVersion).
func storeServesMultiplexing(ctx context.Context, client pd.Client, addr string) (bool, error) {
	stores, err := client.GetAllStores(ctx, pdopt.WithExcludeTombstone())
	if err != nil {
		return false, cerror.WrapError(cerror.ErrGetAllStoresFailed, err)
	}
	for _, store := range stores {
		if store.GetAddress() != addr {
			continue
		}
		ver, err := semver.NewVersion(version.SanitizeVersion(store.GetVersion()))
		if err != nil {
			return false, cerror.WrapError(cerror.ErrNewSemVersion, err)
		}
		return !ver.LessThan(*version.MinMultiplexTiKVVersion), nil
	}
	// a store PD no longer lists: the stream fails and the regions move
	return true, nil
}
