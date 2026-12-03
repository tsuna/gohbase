// Copyright (C) 2015  The GoHBase Authors.  All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package region

import (
	"bufio"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/tsuna/gohbase/hrpc"
	"github.com/tsuna/gohbase/pb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ClientType is a type alias to represent the type of this region client
type ClientType string

type canDeserializeCellBlocks interface {
	// DeserializeCellBlocks populates passed protobuf message with results
	// deserialized from the reader and returns number of bytes read or error.
	DeserializeCellBlocks(proto.Message, []byte) (uint32, error)
}

type canSerializeCellBlocks interface {
	// SerializeCellBlocks serializes RPC into protobuf for metadata
	// as well as cellblocks for payload.
	SerializeCellBlocks([][]byte) (proto.Message, [][]byte, uint32)
	// CellBlocksEnabled returns true if cellblocks are enabled for this RPC
	CellBlocksEnabled() bool
}

var (
	// ErrMissingCallID is used when HBase sends us a response message for a
	// request that we didn't send
	ErrMissingCallID = ServerError{errors.New("got a response with a nonsensical call ID")}

	// ErrClientClosed is returned to rpcs when Close() is called or when client
	// died because of failed send or receive
	ErrClientClosed = ServerError{errors.New("client is closed")}

	// If a Java exception listed here is returned by HBase, the client should
	// reestablish region and attempt to resend the RPC message, potentially via
	// a different region client.
	// The value of exception should be contained in the stack trace.
	javaRegionExceptions = map[string]string{
		"org.apache.hadoop.hbase.NotServingRegionException":       "",
		"org.apache.hadoop.hbase.exceptions.RegionMovedException": "",
		"java.io.IOException": "Cannot append; log is closed",
	}

	// If a Java exception listed here is returned by HBase, the client should
	// backoff and resend the RPC message to the same region and region server.
	// The value of exception should be contained in the stack trace.
	javaRetryableExceptions = map[string]string{
		"org.apache.hadoop.hbase.CallQueueTooBigException":          "",
		"org.apache.hadoop.hbase.exceptions.RegionOpeningException": "",
		"org.apache.hadoop.hbase.quotas.RpcThrottlingException":     "",
		"org.apache.hadoop.hbase.RetryImmediatelyException":         "",
		"org.apache.hadoop.hbase.RegionTooBusyException":            "",
		"org.apache.hadoop.hbase.PleaseHoldException":               "",
	}

	// If a Java exception listed here is returned by HBase, the RegionClient
	// will be closed and a new one should be established.
	// The value of exception should be contained in the stack trace.
	javaServerExceptions = map[string]string{
		"org.apache.hadoop.hbase.regionserver.RegionServerAbortedException": "",
		"org.apache.hadoop.hbase.regionserver.RegionServerStoppedException": "",
		"org.apache.hadoop.hbase.exceptions.MasterStoppedException":         "",
		"org.apache.hadoop.hbase.ipc.ServerNotRunningYetException":          "",
	}
)

const (
	//DefaultLookupTimeout is the default region lookup timeout
	DefaultLookupTimeout = 30 * time.Second
	//DefaultReadTimeout is the default region read timeout
	DefaultReadTimeout = 30 * time.Second
	// DefaultRPCQueueSize is the default size of the RPC queue
	DefaultRPCQueueSize = 100
	// DefaultFlushInterval is the default interval for flushing RPCs
	DefaultFlushInterval = 20 * time.Millisecond
	// DefaultEffectiveUser is the default effective user
	DefaultEffectiveUser = "root"

	// RegionClient is a ClientType that means this will be a normal client
	RegionClient = ClientType("ClientService")

	// MasterClient is a ClientType that means this client will talk to the
	// master server
	MasterClient = ClientType("MasterService")
)

var bufferPool sync.Pool

func newBuffer(size int) []byte {
	v := bufferPool.Get()
	var b []byte
	if v != nil {
		b = v.([]byte)
	}
	return append(b[:0], make([]byte, size)...)
}

func freeBuffer(b []byte) {
	bufferPool.Put(b[:0]) // nolint:staticcheck
}

// ServerError is an error that this region.Client can't recover from.
// The connection to the RegionServer has to be closed and all queued and
// outstanding RPCs will be failed / retried.
type ServerError struct {
	error
}

func formatErr(e any, err error) string {
	if err == nil {
		return fmt.Sprintf("%T", e)
	}
	return fmt.Sprintf("%T: %s", e, err.Error())
}

func (e ServerError) Error() string {
	return formatErr(e, e.error)
}

// RetryableError is an error that indicates the RPC should be retried after backoff
// because the error is transient (e.g. a region being momentarily unavailable).
type RetryableError struct {
	error
}

func (e RetryableError) Error() string {
	return formatErr(e, e.error)
}

// NotServingRegionError is an error that indicates the client should
// reestablish the region and retry the RPC potentially via a different client
type NotServingRegionError struct {
	error
}

func (e NotServingRegionError) Error() string {
	return formatErr(e, e.error)
}

// client manages a connection to a RegionServer.
type client struct {
	connM sync.Mutex
	conn  net.Conn

	// Address of the RegionServer.
	addr  string
	ctype ClientType

	// dialOnce used for concurrent calls to Dial
	dialOnce sync.Once
	// failOnce used for concurrent calls to fail
	failOnce sync.Once

	rpcs chan []hrpc.Call
	done chan struct{}

	// sent contains the mapping of sent call IDs to RPC calls, so that when
	// a response is received it can be tied to the correct RPC
	sentM sync.Mutex // protects sent
	sent  map[uint32]hrpc.Call

	// inFlight is number of rpcs sent to regionserver awaiting response
	inFlightM sync.Mutex // protects inFlight and SetReadDeadline
	inFlight  uint32

	id uint32

	rpcQueueSize  int
	flushInterval time.Duration
	effectiveUser string

	// readTimeout is the maximum amount of time to wait for regionserver reply
	readTimeout time.Duration

	// compressor for cellblocks. if nil, then no compression
	compressor *compressor

	// dialer is used to connect to region servers in non-standard ways
	dialer func(ctx context.Context, network, addr string) (net.Conn, error)

	logger *slog.Logger

	// scan concurrency control
	pingInterval    time.Duration
	scanController  Controller
	scanTokenBucket *tokenBucket
	// controlLoopOnce starts scan-control pings after the first controlled scan request.
	controlLoopOnce sync.Once

	// batch requests concurrency control
	batchRequestsTokenBucket *tokenBucket
}

// QueueRPC will add an rpc call to the queue for processing by the writer goroutine
func (c *client) QueueRPC(rpc hrpc.Call) {
	if c.rpcQueueSize > 1 && hrpc.CanBatch(rpc) {
		c.QueueBatch(rpc.Context(), []hrpc.Call{rpc})
	} else {
		select {
		case <-c.done:
			// An unrecoverable error has occured,
			// region client has been stopped,
			// don't send rpcs
			returnResult(rpc, nil, ErrClientClosed)
		case <-rpc.Context().Done():
			// If the deadline has been exceeded, don't bother sending the
			// request. The function that placed the RPC in our queue should
			// stop waiting for a result and return an error.
		default:
			if err := c.trySend(rpc); err != nil {
				returnResult(rpc, nil, err)
			}
		}
	}
}

// QueueBatch will add rpcs to the queue for processing by the writer
// goroutine
func (c *client) QueueBatch(ctx context.Context, rpcs []hrpc.Call) {
	select {
	case <-ctx.Done():
	case <-c.done:
		// return error results
		res := hrpc.RPCResult{Error: ErrClientClosed}
		for _, c := range rpcs {
			c.ResultChan() <- res
		}
	case c.rpcs <- rpcs:
	}
}

// Close asks this region.Client to close its connection to the RegionServer.
// All queued and outstanding RPCs, if any, will be failed as if a connection
// error had happened.
func (c *client) Close() {
	c.fail(ErrClientClosed)
}

// Addr returns address of the region server the client is connected to
func (c *client) Addr() string {
	return c.addr
}

// String returns a string represintation of the current region client
func (c *client) String() string {
	return fmt.Sprintf("RegionClient{Addr: %s}", c.addr)
}

func (c *client) inFlightUp() error {
	c.inFlightM.Lock()
	c.inFlight++
	// we expect that at least the last request can be completed within readTimeout
	if err := c.conn.SetReadDeadline(time.Now().Add(c.readTimeout)); err != nil {
		c.inFlightM.Unlock()
		return err
	}
	c.inFlightM.Unlock()
	return nil
}

func (c *client) inFlightDown() error {
	c.inFlightM.Lock()
	c.inFlight--
	// reset read timeout if we are not waiting for any responses
	// in order to prevent from closing this client if there are no request
	if c.inFlight == 0 {
		if err := c.conn.SetReadDeadline(time.Time{}); err != nil {
			c.inFlightM.Unlock()
			return err
		}
	}
	c.inFlightM.Unlock()
	return nil
}

func (c *client) fail(err error) {
	c.failOnce.Do(func() {
		if err != ErrClientClosed {
			c.logger.Error("error occured, closing region client", "client", c, "err", err)
		}

		// we don't close c.rpcs channel to make it block in select of QueueRPC
		// and avoid dealing with synchronization of closing it while someone
		// might be sending to it. Go's GC will take care of it.

		// tell goroutines to stop
		close(c.done)

		// close connection to the regionserver
		// to let it know that we can't receive anymore
		// and fail all the rpcs being sent
		if c.conn != nil {
			c.conn.Close()
		}

		c.failSentRPCs()
	})
}

func (c *client) failSentRPCs() {
	// channel is closed, clean up awaiting rpcs
	c.sentM.Lock()
	sent := c.sent
	c.sent = make(map[uint32]hrpc.Call)
	c.sentM.Unlock()

	c.logger.Debug("failing awaiting RPCs", "client", c, "count", len(sent))

	// send error to awaiting rpcs
	for _, rpc := range sent {
		returnResult(rpc, nil, ErrClientClosed)
	}
}

func shouldCongestionControlScan(rpc hrpc.Call) bool {
	scan, isScan := rpc.(*hrpc.Scan)
	// Close, renewal and high priority requests skip congestion control.
	return isScan && !scan.IsClosing() && !scan.RenewalScan() && hrpc.GetPriority(rpc) == 0
}

func (c *client) registerRPC(rpc hrpc.Call) (uint32, error) {
	// Apply congestion control if needed
	if c.scanTokenBucket != nil && shouldCongestionControlScan(rpc) {
		c.controlLoopOnce.Do(func() {
			// Start the controlLoop goroutine when sending the first scan to this RegionServer.
			// This avoids unnecessary pings on connections that have not received scans.
			if c.pingInterval > 0 {
				go c.controlLoop()
			}
		})

		t := time.Now()
		if o, ok := rpc.(hrpc.RPCObserver); ok {
			o.SetQueueTime(t)
		}

		if err := c.scanTokenBucket.take(rpc.Context()); err != nil {
			if errors.Is(err, tokenClosedErr) {
				return 0, ErrClientClosed
			}
			return 0, err
		}
		scanQueueLatency.WithLabelValues(c.addr).Observe(time.Since(t).Seconds())
	}

	if _, isMulti := rpc.(*multi); isMulti && c.batchRequestsTokenBucket != nil {
		// Use tryTake first to detect whether the concurrency limit was reached.
		if !c.batchRequestsTokenBucket.tryTake() {
			if err := c.batchRequestsTokenBucket.take(rpc.Context()); err != nil {
				if errors.Is(err, tokenClosedErr) {
					return 0, ErrClientClosed
				}
				return 0, err
			}
			concurrentBatchRequestsLimitHit.WithLabelValues(c.addr).Inc()
		}
	}

	currID := atomic.AddUint32(&c.id, 1)
	c.sentM.Lock()
	c.sent[currID] = rpc
	c.sentM.Unlock()
	return currID, nil
}

func (c *client) unregisterRPC(id uint32) hrpc.Call {
	c.sentM.Lock()
	rpc := c.sent[id]
	delete(c.sent, id)
	c.sentM.Unlock()

	if rpc == nil {
		return nil
	}

	// Return the scan token only for requests subject to congestion control.
	if c.scanTokenBucket != nil && shouldCongestionControlScan(rpc) {
		c.scanTokenBucket.release()
	}

	if _, isMulti := rpc.(*multi); isMulti && c.batchRequestsTokenBucket != nil {
		c.batchRequestsTokenBucket.release()
	}

	return rpc
}

func (c *client) processRPCs() {
	// TODO: flush when the size is too large
	// TODO: if multi has only one call, send that call instead
	m := newMulti(c.rpcQueueSize)
	defer func() {
		m.returnResults(nil, ErrClientClosed)
	}()

	flush := func(reason string) {
		c.logger.Debug("flushing MultiRequest", "len", m.len(), "addr", c.Addr())

		flushReasonCount.With(prometheus.Labels{
			"reason": reason,
		}).Inc()
		flushSize.WithLabelValues(c.Addr()).Observe(float64(m.len()))

		if err := c.trySend(m); err != nil {
			m.returnResults(nil, err)
		}

		// Start preparing for the next batch
		m = newMulti(c.rpcQueueSize)
	}

	for {
		// first loop is to accomodate request heavy workload
		// it will batch as long as conccurent writers are sending
		// new rpcs or until multi is filled up
		for {
			select {
			case <-c.done:
				return
			case rpcs := <-c.rpcs:
				// have things queued up, batch them
				if !m.add(rpcs) {
					// can still put more rpcs into batch
					continue
				}
			default:
				// no more rpcs queued up
			}
			break
		}

		if l := m.len(); l == 0 {
			// wait for the next batch
			select {
			case <-c.done:
				return
			case rpcs := <-c.rpcs:
				m.add(rpcs)
			}
			continue
		} else if l >= c.rpcQueueSize || c.flushInterval == 0 {
			// batch is full, flush
			flush("queue full")
			continue
		}

		// second loop is to accomodate less frequent callers
		// that would like to maximize their batches at the expense
		// of waiting for flushInteval
		timer := time.NewTimer(c.flushInterval)
		reason := ""
		for {
			select {
			case <-c.done:
				return
			case <-timer.C:
				reason = "timeout"
				// time to flush
			case rpcs := <-c.rpcs:
				if !m.add(rpcs) {
					// can still put more rpcs into batch
					continue
				}
				reason = "queue full"
				// batch is full
				if !timer.Stop() {
					<-timer.C
				}
			}
			break
		}
		flush(reason)
	}
}

func returnResult(c hrpc.Call, msg proto.Message, err error) {
	if m, ok := c.(*multi); ok {
		m.returnResults(msg, err)
	} else {
		c.ResultChan() <- hrpc.RPCResult{Msg: msg, Error: err}
	}
}

func (c *client) trySend(rpc hrpc.Call) (err error) {
	if id, err := c.send(rpc); err != nil {
		if _, ok := err.(ServerError); ok {
			c.fail(err)
		}
		if r := c.unregisterRPC(id); r != nil {
			c.trackRPCResult(r, "error")
			// we are the ones to unregister the rpc,
			// return err to notify client of it
			return err
		}

		if id == 0 {
			// Error should be return for RPC that failed on registration stage
			// becaus of rpc context cancelation
			return err
		}
	}
	return nil
}

func (c *client) receiveRPCs() {
	reader := bufio.NewReader(c.conn)
	for {
		select {
		case <-c.done:
			return
		default:
			if err := c.receive(reader); err != nil {
				if _, ok := err.(ServerError); ok {
					// fail the client and let the callers establish a new one
					c.fail(err)
					return
				}
				// in other cases we consider that the region client is healthy
				// and return the error to caller to let them retry
			}
		}
	}
}

func (c *client) trackRPCResult(rpc hrpc.Call, status string) {
	callsCount := make(map[string]int, 0)
	if m, ok := rpc.(*multi); ok {
		for _, call := range m.calls {
			if call != nil {
				callsCount[call.Name()] += 1
			}
		}
	} else {
		rpcResultCount.WithLabelValues(
			rpc.Name(), status, "unary").Inc()
	}

	for callName, count := range callsCount {
		rpcResultCount.WithLabelValues(
			callName, status, "batch").Add(float64(count))
	}
}

func (c *client) receive(r io.Reader) (err error) {
	var (
		sz       [4]byte
		header   pb.ResponseHeader
		response proto.Message
	)

	_, err = io.ReadFull(r, sz[:])
	if err != nil {
		return ServerError{err}
	}

	size := binary.BigEndian.Uint32(sz[:])
	b := make([]byte, size)

	_, err = io.ReadFull(r, b)
	if err != nil {
		return ServerError{err}
	}

	// unmarshal header
	headerBytes, headerLen := protowire.ConsumeBytes(b)
	if headerLen < 0 {
		return ServerError{fmt.Errorf("failed to decode the response header: %v",
			protowire.ParseError(headerLen))}
	}
	if err = proto.Unmarshal(headerBytes, &header); err != nil {
		return ServerError{fmt.Errorf("failed to decode the response header: %v", err)}
	}

	if header.CallId == nil {
		return ErrMissingCallID
	}

	callID := *header.CallId
	rpc := c.unregisterRPC(callID)
	if rpc == nil {
		return ServerError{fmt.Errorf("got a response with an unexpected call ID: %d", callID)}
	}

	if err := c.inFlightDown(); err != nil {
		// The RPC is no longer in sent map, so shutdown cannot deliver its result.
		rpcErr := ServerError{err}
		c.trackRPCResult(rpc, "error")
		returnResult(rpc, nil, rpcErr)
		return rpcErr
	}

	select {
	case <-rpc.Context().Done():
		// context has expired, don't bother deserializing
		return
	default:
	}

	// Here we know for sure that we got a response for rpc we asked.
	// It's our responsibility to deliver the response or error to the
	// caller as we unregistered the rpc.
	defer func() {
		status := "ok"
		if err != nil {
			status = "error"
		}
		c.trackRPCResult(rpc, status)
		returnResult(rpc, response, err)
	}()

	if header.Exception != nil {
		err = exceptionToError(*header.Exception.ExceptionClassName, *header.Exception.StackTrace)
		return
	}

	response = rpc.NewResponse()

	responseBytes, responseLen := protowire.ConsumeBytes(b[headerLen:])
	if responseLen < 0 {
		err = RetryableError{fmt.Errorf("failed to decode the response: %s",
			protowire.ParseError(responseLen))}
		return
	}

	if err = proto.Unmarshal(responseBytes, response); err != nil {
		err = RetryableError{fmt.Errorf("failed to decode the response: %s", err)}
		return
	}

	var cellsLen uint32
	if header.CellBlockMeta != nil {
		cellsLen = header.CellBlockMeta.GetLength()
	}
	if d, ok := rpc.(canDeserializeCellBlocks); ok {
		b := b[size-cellsLen:]
		if c.compressor != nil {
			b, err = c.compressor.decompressCellblocks(b)
			if err != nil {
				err = RetryableError{fmt.Errorf("failed to decompress the response: %s", err)}
				return
			}
		}
		var nread uint32
		nread, err = d.DeserializeCellBlocks(response, b)
		if err != nil {
			err = RetryableError{fmt.Errorf("failed to decode the response: %s", err)}
			return
		}

		if int(nread) < len(b) {
			err = RetryableError{
				fmt.Errorf("short read: buffer length %d, read %d", len(b), nread)}
			return
		}
	}
	return
}

func exceptionToError(class, stack string) error {
	err := fmt.Errorf("HBase Java exception %s:\n%s", class, stack)
	if s, ok := javaRetryableExceptions[class]; ok && strings.Contains(stack, s) {
		return RetryableError{err}
	} else if s, ok := javaRegionExceptions[class]; ok && strings.Contains(stack, s) {
		return NotServingRegionError{err}
	} else if s, ok := javaServerExceptions[class]; ok && strings.Contains(stack, s) {
		return ServerError{err}
	}
	return err
}

// write sends the given buffer to the RegionServer.
func (c *client) write(buf []byte) error {
	_, err := c.conn.Write(buf)
	return err
}

// sendHello sends the "hello" message needed when opening a new connection.
func (c *client) sendHello() error {
	connHeader := &pb.ConnectionHeader{
		UserInfo: &pb.UserInformation{
			EffectiveUser: proto.String(c.effectiveUser),
		},
		ServiceName:         proto.String(string(c.ctype)),
		CellBlockCodecClass: proto.String("org.apache.hadoop.hbase.codec.KeyValueCodec"),
	}
	if c.compressor != nil {
		// if we have compression enabled, specify the compressor class
		connHeader.CellBlockCompressorClass = proto.String(c.compressor.CellBlockCompressorClass())
	}
	data, err := proto.Marshal(connHeader)
	if err != nil {
		return fmt.Errorf("failed to marshal connection header: %s", err)
	}

	const header = "HBas\x00\x50" // \x50 = Simple Auth.
	buf := make([]byte, 0, len(header)+4+len(data))
	buf = append(buf, header...)
	buf = buf[:len(header)+4]
	binary.BigEndian.PutUint32(buf[6:], uint32(len(data)))
	buf = append(buf, data...)
	return c.write(buf)
}

// send sends an RPC out to the wire.
// Returns the response (for now, as the call is synchronous).
func (c *client) send(rpc hrpc.Call) (uint32, error) {
	var request proto.Message
	var cellblocks net.Buffers
	var cellblocksLen uint32
	if s, ok := rpc.(canSerializeCellBlocks); ok && s.CellBlocksEnabled() {
		// request can be serialized to cellblocks
		request, cellblocks, cellblocksLen = s.SerializeCellBlocks(nil)

		if c.compressor != nil {
			// we have compressor, encode the cellblocks
			compressed := c.compressor.compressCellblocks(cellblocks, cellblocksLen)
			defer freeBuffer(compressed)
			cellblocks = net.Buffers{compressed}
			cellblocksLen = uint32(len(compressed))
		}
	} else {
		// plain protobuf request
		request = rpc.ToProto()
	}

	// we have to register rpc after we marshal because
	// registered rpc can fail before it was even sent
	// in all the cases where c.fail() is called.
	// If that happens, client can retry sending the rpc
	// again potentially changing it's contents.
	id, err := c.registerRPC(rpc)
	if err != nil {
		return 0, err
	}
	if o, ok := rpc.(hrpc.RPCObserver); ok {
		o.SetSendTime(time.Now())
	}

	b, err := marshalProto(rpc, id, request, cellblocksLen)
	if err != nil {
		return id, err
	}

	rpcSize.WithLabelValues(c.Addr()).Observe(float64(uint32(len(b)) + cellblocksLen))
	if cellblocks != nil {
		bfs := append(net.Buffers{b}, cellblocks...)
		_, err = bfs.WriteTo(c.conn)
	} else {
		err = c.write(b)
	}
	if err != nil {
		return id, ServerError{err}
	}

	if err := c.inFlightUp(); err != nil {
		return id, ServerError{err}
	}
	return id, nil
}

var headerPool = sync.Pool{
	New: func() any {
		return &pb.RequestHeader{}
	},
}

func getHeader() *pb.RequestHeader {
	return headerPool.Get().(*pb.RequestHeader)
}

func returnHeader(header *pb.RequestHeader) {
	header.Reset()
	headerPool.Put(header)
}

var pbTrue = proto.Bool(true)

func marshalProto(rpc hrpc.Call, callID uint32, request proto.Message,
	cellblocksLen uint32) ([]byte, error) {
	header := getHeader()
	defer returnHeader(header)
	header.MethodName = proto.String(rpc.Name())
	header.RequestParam = pbTrue
	header.CallId = &callID
	if p := hrpc.GetPriority(rpc); p > 0 {
		header.Priority = &p
	}

	if attrs := hrpc.GetHeaderAttributes(rpc); len(attrs) > 0 {
		header.Attribute = attrs
	}

	if cellblocksLen > 0 {
		header.CellBlockMeta = &pb.CellBlockMeta{
			Length: &cellblocksLen,
		}
	}

	// Wire protocol:
	//
	// 4 byte total length
	//
	// Protobuf data:
	// varint length of header
	// <header>
	// varint length of request
	// <request>
	//
	// Cellblocks:
	// <cellblocks>
	//
	// As an optimization we use the net.Buffers.WriteTo API below to
	// send a [][]byte in a single writev syscall rather than making a
	// write syscall per []byte or concatenating the [][]byte into a
	// single []byte. The cellblocks data is already organized into an
	// [][]byte, so we just need to encode the total length and the
	// protobuf data into a []byte.

	if request == nil {
		return nil, errors.New("failed to marshal request: proto: Marshal called with nil")
	}

	headerSize := proto.Size(header)
	requestSize := proto.Size(request)

	protobufLen := protowire.SizeVarint(uint64(headerSize)) + headerSize +
		protowire.SizeVarint(uint64(requestSize)) + requestSize
	totalLen := uint32(protobufLen) + cellblocksLen

	b := make([]byte, 4, 4+protobufLen)

	binary.BigEndian.PutUint32(b, totalLen)

	b = protowire.AppendVarint(b, uint64(headerSize))
	b, err := proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(b, header)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request header: %s", err)
	}

	b = protowire.AppendVarint(b, uint64(requestSize))
	b, err = proto.MarshalOptions{UseCachedSize: true}.MarshalAppend(b, request)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %s", err)
	}
	if len(b) != 4+protobufLen {
		// This shouldn't ever happen, if it does there is a bug in
		// the size calculation.
		panic(fmt.Errorf("size of data sent doesn't match expected. expected: %d actual: %d"+
			"headerSize: %d requestSize: %d\nheader: %s\nrequest: %s",
			4+protobufLen, len(b), headerSize, requestSize, header, request))
	}
	return b, nil
}

func (c *client) MarshalJSON() ([]byte, error) {

	type Address struct {
		Network string
		Address string
	}

	// the status of the Done channel as a string. Closed if its done, Not Closed o.w
	var done_status string
	if c.done != nil {
		select {
		case <-c.done:
			done_status = "Closed"
		default:
			done_status = "Not Closed"
		}
	}

	c.inFlightM.Lock()
	inFlight := c.inFlight
	c.inFlightM.Unlock()

	// if conn is nil then we don't want to panic. So just get the addresses if conn is not nil
	var localAddr, remoteAddr Address
	c.connM.Lock()
	conn := c.conn
	c.connM.Unlock()
	if conn != nil {
		localAddress := conn.LocalAddr()
		remoteAddress := conn.RemoteAddr()
		localAddr = Address{localAddress.Network(), localAddress.String()}
		remoteAddr = Address{remoteAddress.Network(), remoteAddress.String()}
	}

	state := struct {
		ConnectionLocalAddress  Address
		ConnectionRemoteAddress Address
		RegionServerAddress     string
		ClientType              ClientType
		InFlight                uint32
		Id                      uint32
		Done_status             string
	}{
		ConnectionLocalAddress:  localAddr,
		ConnectionRemoteAddress: remoteAddr,
		RegionServerAddress:     c.addr,
		ClientType:              c.ctype,
		InFlight:                inFlight,
		Id:                      atomic.LoadUint32(&c.id),
		Done_status:             done_status,
	}

	return json.Marshal(state)
}

// controlLoop runs periodic ping Get requests to measure latency and implement congestion control
func (c *client) controlLoop() {
	c.logger.Info("starting ping loop", "interval", c.pingInterval)

	ticker := time.NewTicker(c.pingInterval)
	defer ticker.Stop()

	// Create a dummy region for ping requests - use hbase:meta which always exists
	pingRegion := NewInfo(
		1,               // region ID
		[]byte("hbase"), // namespace
		[]byte("meta"),  // table
		[]byte("dummy"), // dummy name
		nil,             // startKey
		nil,             // stopKey
	)

	ctx := context.Background()

	// Closed loop, we are waiting for the response from the server before sending next ping
	for {
		select {
		case <-c.done:
			return
		case <-ticker.C:
			// Create a new Get request for each ping - use a non-existent row key
			// This will return quickly with no data
			get, err := hrpc.NewGet(ctx, []byte("hbase:meta"), []byte("ping"))
			if err != nil {
				c.logger.Error("failed to create ping get", "error", err)
				continue
			}
			get.SetRegion(pingRegion)

			start := time.Now()

			// Send the get request
			err = c.trySend(get)

			if err != nil {
				c.logger.Debug("ping send failure", "err", err)
				continue
			}

			// Wait for the response
			result := <-get.ResultChan()

			// We expect that response will have an exception,
			// but ServerError means client is failed and goroutine should exit.
			if _, ok := result.Error.(ServerError); ok {
				return
			}

			latency := time.Since(start)

			// Record the latency and update tokens if needed
			pingLatency.WithLabelValues(c.addr).Observe(latency.Seconds())
			maxScans, changed := c.scanController.Latency(latency)
			if changed {
				c.scanTokenBucket.setCapacity(maxScans)
				concurrentScans.WithLabelValues(c.addr).Set(float64(maxScans))
			}

			c.logger.Debug("ping", "error", result.Error, "latency", latency)
		}
	}
}
