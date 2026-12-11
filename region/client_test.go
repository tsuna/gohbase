// Copyright (C) 2015  The GoHBase Authors.  All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package region

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/tsuna/gohbase/compression/snappy"
	"github.com/tsuna/gohbase/hrpc"
	"github.com/tsuna/gohbase/pb"
	"github.com/tsuna/gohbase/test"
	"github.com/tsuna/gohbase/test/mock"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

func TestErrors(t *testing.T) {
	ue := ServerError{fmt.Errorf("oops")}
	if ue.Error() != "region.ServerError: oops" {
		t.Errorf("Wrong error message. Got %q, wanted %q", ue, "region.ServerError: oops")
	}
}

func TestWrite(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn: mockConn,
	}

	// check if Write returns an error
	expectErr := errors.New("nope")
	mockConn.EXPECT().Write(gomock.Any()).Return(0, expectErr).Times(1)
	err := c.write([]byte("lol"))
	if err != expectErr {
		t.Errorf("expected %v, got %v", expectErr, err)
	}

	// check if it actually writes the right data
	expected := []byte("lol")
	mockConn.EXPECT().Write(gomock.Any()).Return(3, nil).Times(1).Do(func(buf []byte) {
		if !bytes.Equal(expected, buf) {
			t.Errorf("expected %v, got %v", expected, buf)
		}
	})
	err = c.write(expected)
	if err != nil {
		t.Errorf("Was expecting error, but got one: %#v", err)
	}
}

func TestSendHello(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:          mockConn,
		effectiveUser: "root",
		ctype:         RegionClient,
	}

	// check if it's sending the right "hello" for RegionClient
	mockConn.EXPECT().Write(gomock.Any()).Return(78, nil).Times(1).Do(func(buf []byte) {
		expected := []byte("HBas\x00P\x00\x00\x00D\n\x06\n\x04root\x12\rClientService\x1a+" +
			"org.apache.hadoop.hbase.codec.KeyValueCodec")
		if !bytes.Equal(expected, buf) {
			t.Errorf("expected %v, got %v", expected, buf)
		}
	})
	err := c.sendHello()
	if err != nil {
		t.Errorf("Wasn't expecting error, but got one: %#v", err)
	}

	// check if it sends the right "hello" for MasterClient
	c.ctype = MasterClient
	mockConn.EXPECT().Write(gomock.Any()).Return(78, nil).Times(1).Do(func(buf []byte) {
		expected := []byte("HBas\x00P\x00\x00\x00D\n\x06\n\x04root\x12\rMasterService\x1a+" +
			"org.apache.hadoop.hbase.codec.KeyValueCodec")
		if !bytes.Equal(expected, buf) {
			t.Errorf("expected %v, got %v", expected, buf)
		}
	})
	err = c.sendHello()
	if err != nil {
		t.Errorf("Was expecting error, but got one: %#v", err)
	}

	c.compressor = &compressor{Codec: mockCodec{}}
	// check if compressor is getting sent
	c.ctype = RegionClient
	mockConn.EXPECT().Write(gomock.Any()).Return(78, nil).Times(1).Do(func(buf []byte) {
		expected := []byte("HBas\x00P\x00\x00\x00J\n\x06\n\x04root\x12\rClientService\x1a+" +
			"org.apache.hadoop.hbase.codec.KeyValueCodec\"\x04mock")
		if !bytes.Equal(expected, buf) {
			t.Errorf("expected %q, got %q", expected, buf)
		}
	})
	err = c.sendHello()
	if err != nil {
		t.Errorf("Was expecting error, but got one: %#v", err)
	}
}

func TestFail(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:   mockConn,
		done:   make(chan struct{}),
		rpcs:   make(chan []hrpc.Call),
		sent:   make(map[uint32]hrpc.Call),
		logger: slog.Default(),
	}
	expectedErr := errors.New("oooups")

	// check that connection Close is called only once
	mockConn.EXPECT().Close().Times(1)

	// run multiple in parallel to make sure everything is called only once
	var wg sync.WaitGroup
	for range 100 {
		wg.Go(func() {
			c.fail(expectedErr)
		})
	}
	wg.Wait()

	// check if done channel is closed to notify goroutines to stop
	// if close(c.done) is called more than once, it would panic
	select {
	case <-time.After(2 * time.Second):
		t.Errorf("done hasn't been closed")
	case _, more := <-c.done:
		if more {
			t.Error("expected done to be closed")
		}
	}

	// check that failing undialed client doesn't panic
	c = &client{
		done:   make(chan struct{}),
		rpcs:   make(chan []hrpc.Call),
		sent:   make(map[uint32]hrpc.Call),
		logger: slog.Default(),
	}
	c.fail(expectedErr)
}

type mc struct {
	*mock.MockConn

	closed uint32
}

func (c *mc) Write(b []byte) (n int, err error) {
	if v := atomic.LoadUint32(&c.closed); v != 0 {
		return 0, errors.New("closed connection")
	}
	return 0, nil
}

func (c *mc) Close() error {
	atomic.AddUint32(&c.closed, 1)
	return nil
}

func TestQueueRPCMultiWithClose(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	mockConn := mock.NewMockConn(ctrl)
	mockConn.EXPECT().SetReadDeadline(gomock.Any()).AnyTimes()

	ncalls := 1000

	c := &client{
		conn:          &mc{MockConn: mockConn},
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  10,
		flushInterval: 30 * time.Millisecond,
		logger:        slog.Default(),
	}

	var wgProcessRPCs sync.WaitGroup
	wgProcessRPCs.Go(func() {
		c.processRPCs()
	})

	calls := make([]hrpc.Call, ncalls)
	for i := range calls {
		call, err := hrpc.NewGet(context.Background(), []byte("yolo"), []byte("swag"))
		if err != nil {
			t.Fatal(err)
		}
		call.SetRegion(reg0)
		calls[i] = call
	}

	for _, call := range calls {
		go c.QueueRPC(call)
	}

	t.Log("Closing")

	c.Close()

	t.Log("Closed")

	// check that all calls are not stuck and get an error
	for _, call := range calls {
		r := <-call.ResultChan()
		if r.Error == nil {
			t.Error("got no error")
		}
	}

	t.Log("Wait")
	wgProcessRPCs.Wait()
}

type rpcMatcher struct {
	payload []byte
}

func (m rpcMatcher) Matches(x any) bool {
	data, ok := x.([]byte)
	if !ok {
		return false
	}
	return bytes.HasSuffix(data, m.payload)
}

func (m rpcMatcher) String() string {
	return fmt.Sprintf("RPC payload is equal to %q", m.payload)
}

func newRPCMatcher(payload []byte) gomock.Matcher {
	return rpcMatcher{payload: payload}
}

func TestProcessRPCsWithFail(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	mockConn := mock.NewMockConn(ctrl)
	mockConn.EXPECT().Close()

	ncalls := 100

	c := &client{
		conn: mockConn,
		rpcs: make(chan []hrpc.Call),
		done: make(chan struct{}),
		sent: make(map[uint32]hrpc.Call),
		// never send anything
		rpcQueueSize:  ncalls + 1,
		flushInterval: 1000 * time.Hour,
		logger:        slog.Default(),
	}

	var wgProcessRPCs sync.WaitGroup
	wgProcessRPCs.Go(func() {
		c.processRPCs()
	})

	calls := make([]hrpc.Call, ncalls)
	for i := range calls {
		call, err := hrpc.NewGet(context.Background(), []byte("yolo"), []byte("swag"))
		if err != nil {
			t.Fatal(err)
		}
		call.SetRegion(reg0)
		calls[i] = call
	}

	for _, call := range calls {
		c.QueueRPC(call)
	}

	c.fail(errors.New("OOOPS"))

	// check that all calls are not stuck and get an error
	for _, call := range calls {
		r := <-call.ResultChan()
		if r.Error != ErrClientClosed {
			t.Errorf("got unexpected error %v, expected %v", r.Error, ErrClientClosed)
		}
	}

	wgProcessRPCs.Wait()
}

func mockRPCProto(row string) (proto.Message, []byte) {
	regionType := pb.RegionSpecifier_REGION_NAME
	r := &pb.RegionSpecifier{
		Type:  &regionType,
		Value: []byte("yolo"),
	}
	get := &pb.GetRequest{Region: r, Get: &pb.Get{Row: []byte(row)}}

	var b []byte
	var err error
	b = protowire.AppendVarint(b, uint64(proto.Size(get)))
	b, err = proto.MarshalOptions{}.MarshalAppend(b, get)
	if err != nil {
		panic(err)
	}
	return get, b
}

func TestQueueRPC(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	queueSize := 30
	flushInterval := 20 * time.Millisecond
	mockConn := mock.NewMockConn(ctrl)
	mockConn.EXPECT().SetReadDeadline(gomock.Any()).AnyTimes()
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  queueSize,
		flushInterval: flushInterval,
		logger:        slog.Default(),
	}
	var wgProcessRPCs sync.WaitGroup
	wgProcessRPCs.Go(func() {
		c.processRPCs() // Writer goroutine
	})

	// define rpcs behaviour
	var wgWrites sync.WaitGroup
	calls := make([]hrpc.Call, 100)
	ctx := context.Background()
	for i := range calls {
		wgWrites.Add(1)
		mockCall := mock.NewMockCall(ctrl)
		mockCall.EXPECT().Name().Return("Get").Times(1)
		p, payload := mockRPCProto(fmt.Sprintf("rpc_%d", i))
		mockCall.EXPECT().ToProto().Return(p).Times(1)
		mockCall.EXPECT().Context().Return(ctx).AnyTimes()
		mockCall.EXPECT().Description().AnyTimes()
		mockCall.EXPECT().ResultChan().Return(make(chan hrpc.RPCResult, 1)).Times(1)
		calls[i] = mockCall

		// we expect that it eventually writes to connection
		mockConn.EXPECT().Write(newRPCMatcher(payload)).Times(1).Return(14+len(payload), nil).Do(
			func(buf []byte) { wgWrites.Done() })
	}

	// queue calls in parallel
	for _, call := range calls {
		go func(call hrpc.Call) {
			c.QueueRPC(call)
		}(call)
	}

	// wait till all writes complete
	wgWrites.Wait()

	// check sent map
	if len(c.sent) != len(calls) {
		t.Errorf("expected len(c.sent) be %d, got %d", len(calls), len(c.sent))
	}

	var wg sync.WaitGroup
	// now we fail the regionserver, and try to queue stuff
	mockConn.EXPECT().Close().Times(1)
	c.fail(errors.New("ooups"))
	for range 100 {
		wg.Go(func() {
			result := make(chan hrpc.RPCResult, 1)
			mockCall := mock.NewMockCall(ctrl)
			mockCall.EXPECT().Context().Return(ctx).AnyTimes()
			mockCall.EXPECT().Description().AnyTimes()
			mockCall.EXPECT().ResultChan().Return(result).Times(1)
			c.QueueRPC(mockCall)
			r := <-result
			err, ok := r.Error.(ServerError)
			if !ok {
				t.Errorf("Expected ServerError error")
				return
			}
			if ErrClientClosed != err {
				t.Errorf("expected %v, got %v", ErrClientClosed, err)
			}
		})
	}
	wg.Wait()
	wgProcessRPCs.Wait()
}

func TestServerErrorWrite(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	queueSize := 1
	flushInterval := 10 * time.Millisecond
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  queueSize,
		flushInterval: flushInterval,
		logger:        slog.Default(),
	}
	// define rpcs behaviour
	mockCall := mock.NewMockCall(ctrl)
	p, payload := mockRPCProto("rpc")
	mockCall.EXPECT().ToProto().Return(p).Times(1)
	mockCall.EXPECT().Name().Return("Get").Times(1)
	mockCall.EXPECT().Context().Return(context.Background()).AnyTimes()
	mockCall.EXPECT().Description().AnyTimes()
	result := make(chan hrpc.RPCResult, 1)
	mockCall.EXPECT().ResultChan().Return(result).Times(1)
	// we expect that it eventually writes to connection
	expErr := errors.New("Write failure")
	mockConn.EXPECT().Write(newRPCMatcher(payload)).Times(1).Return(0, expErr)
	mockConn.EXPECT().Close()

	c.QueueRPC(mockCall)
	// check that processRPCs exists
	c.processRPCs()
	r := <-result
	if ErrClientClosed != r.Error {
		t.Errorf("expected %v, got %v", ErrClientClosed, r.Error)
	}
	if len(c.sent) != 0 {
		t.Errorf("Expected all awaiting rpcs to be processed, %d left", len(c.sent))
	}
}

func TestServerErrorRead(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	queueSize := 1
	flushInterval := 10 * time.Millisecond
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  queueSize,
		flushInterval: flushInterval,
		logger:        slog.Default(),
	}
	// define rpcs behavior
	mockCall := mock.NewMockCall(ctrl)
	result := make(chan hrpc.RPCResult, 1)
	mockCall.EXPECT().ResultChan().Return(result).Times(1)
	mockConn.EXPECT().Read(gomock.Any()).Return(0, errors.New("read failure"))
	mockConn.EXPECT().Close()

	// pretend we already unqueued and sent the rpc
	c.sent[1] = mockCall
	// now try receiving result, should call fail
	c.receiveRPCs()
	_, more := <-c.done
	if more {
		t.Error("expected done to be closed")
	}
	// finish reading from c.rpc to clean up the c.sent map
	c.processRPCs()
	if len(c.sent) != 0 {
		t.Errorf("Expected all awaiting rpcs to be processed, %d left", len(c.sent))
	}
	r := <-result
	if ErrClientClosed != r.Error {
		t.Errorf("expected %v, got %v", ErrClientClosed, r.Error)
	}
}

// TestReceiveCloseDuringReadDeadlineReset verifies that the reader completes an RPC
// when Close races with resetting the read deadline for the last outstanding request.
// receive has already removed the RPC from sent at this point, so shutdown cannot
// fail it. Returning on the deadline error without delivering a result would leave
// callers waiting indefinitely, since the normal result-delivery defer has not yet
// been registered.
//
// The mock SetReadDeadline callback checks that sent is empty, calls Close, and
// returns net.ErrClosed to force this ordering without relying on goroutine timing.
// The subtests cover a single write and a batch of 47 writes, requiring every call
// to receive the error even though shutdown can no longer find its RPC.
func TestReceiveCloseDuringReadDeadlineReset(t *testing.T) {
	for _, numCalls := range []int{1, 47} {
		t.Run(fmt.Sprintf("calls=%d", numCalls), func(t *testing.T) {
			ctrl := test.NewController(t)
			defer ctrl.Finish()
			mockConn := mock.NewMockConn(ctrl)
			c := &client{
				conn:     mockConn,
				done:     make(chan struct{}),
				sent:     make(map[uint32]hrpc.Call),
				inFlight: 1,
				logger:   slog.Default(),
			}

			calls := make([]hrpc.Call, numCalls)
			for i := range calls {
				call, err := hrpc.NewPutStr(context.Background(), "test1", "row",
					map[string]map[string][]byte{"cf": {"key": []byte("value")}})
				if err != nil {
					t.Fatal(err)
				}
				calls[i] = call
			}
			if numCalls == 1 {
				c.sent[1] = calls[0]
			} else {
				batch := newMulti(numCalls)
				batch.add(calls)
				c.sent[1] = batch
			}

			// Close after receive removes the RPC from sent, but before it delivers results.
			mockConn.EXPECT().SetReadDeadline(time.Time{}).DoAndReturn(func(time.Time) error {
				if len(c.sent) != 0 {
					t.Fatal("RPC is still pending when resetting the read deadline")
				}
				c.Close()
				return net.ErrClosed
			})
			mockConn.EXPECT().Close().Return(nil)

			header, err := proto.Marshal(&pb.ResponseHeader{CallId: proto.Uint32(1)})
			if err != nil {
				t.Fatal(err)
			}
			response := protowire.AppendBytes(nil, header)
			packet := make([]byte, 4)
			binary.BigEndian.PutUint32(packet, uint32(len(response)))
			packet = append(packet, response...)

			wantErr := ServerError{net.ErrClosed}
			if err := c.receive(bytes.NewReader(packet)); err != wantErr {
				t.Fatalf("receive returned %v, want %v", err, wantErr)
			}
			for i, call := range calls {
				select {
				case result := <-call.ResultChan():
					if result.Error != wantErr {
						t.Errorf("call %d returned %v, want %v", i, result.Error, wantErr)
					}
				default:
					t.Errorf("call %d received no result after Close", i)
				}
			}
		})
	}
}

func TestServerErrorExceptionResponse(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	mockConn.EXPECT().SetReadDeadline(gomock.Any()).Times(2)
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  1,
		flushInterval: 1000 * time.Second,
	}

	rpc, err := hrpc.NewGetStr(context.Background(), "test1", "yolo")
	if err != nil {
		t.Fatalf("Failed to create Get request: %s", err)
	}

	c.registerRPC(rpc)
	if err := c.inFlightUp(); err != nil {
		t.Fatal(err)
	}

	var response []byte
	header := &pb.ResponseHeader{
		CallId: proto.Uint32(1),
		Exception: &pb.ExceptionResponse{
			ExceptionClassName: proto.String(
				"org.apache.hadoop.hbase.regionserver.RegionServerAbortedException"),
			StackTrace: proto.String("ooops"),
		},
	}

	response = protowire.AppendVarint(response, uint64(proto.Size(header)))
	response, err = proto.MarshalOptions{}.MarshalAppend(response, header)
	if err != nil {
		t.Fatal(err)
	}

	mockConn.EXPECT().Read(readBufSizeMatcher{l: 4}).Times(1).Return(4, nil).
		Do(func(buf []byte) { binary.BigEndian.PutUint32(buf, uint32(len(response))) })

	mockConn.EXPECT().Read(readBufSizeMatcher{l: len(response)}).Times(1).
		Return(len(response), nil).Do(func(buf []byte) { copy(buf, response) })

	expErr := exceptionToError(
		"org.apache.hadoop.hbase.regionserver.RegionServerAbortedException", "ooops")

	err = c.receive(mockConn)
	if _, ok := err.(ServerError); !ok {
		if err.Error() != expErr.Error() {
			t.Fatalf("expected ServerError with message %q, got %T: %v", expErr, err, err)
		}
	}

	re := <-rpc.ResultChan()
	if re.Error != err {
		t.Errorf("expected error %v, got %v", err, re.Error)
	}
}

func TestExceptionToError(t *testing.T) {
	tcases := []struct {
		class string
		stack string
		out   error
	}{
		{
			class: "java.io.IOException",
			stack: "ooops",
			out:   errors.New("HBase Java exception java.io.IOException:\nooops"),
		},
		{
			class: "java.io.IOException",
			stack: "Cannot append; log is closed\nblahblah",
			out: NotServingRegionError{errors.New("HBase Java exception java.io.IOException:\n" +
				"Cannot append; log is closed\nblahblah")},
		},
		{
			class: "org.apache.hadoop.hbase.CallQueueTooBigException",
			stack: "blahblah",
			out: RetryableError{errors.New(
				"HBase Java exception org.apache.hadoop.hbase.CallQueueTooBigException:\n" +
					"blahblah")},
		},
	}
	for _, tcase := range tcases {
		t.Run(tcase.class, func(t *testing.T) {
			err := exceptionToError(tcase.class, tcase.stack)
			if !reflect.DeepEqual(err, tcase.out) {
				t.Fatalf("expected error %q, got error %q", tcase.out, err)
			}
		})
	}
}

func TestReceiveDecodeProtobufError(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn: mockConn,
		done: make(chan struct{}),
		sent: make(map[uint32]hrpc.Call),
	}

	mockCall := mock.NewMockCall(ctrl)
	result := make(chan hrpc.RPCResult, 1)
	mockCall.EXPECT().ResultChan().Return(result).Times(1)
	mockCall.EXPECT().NewResponse().Return(&pb.MutateResponse{}).Times(1)
	mockCall.EXPECT().Context().Return(context.Background()).Times(1)
	mockCall.EXPECT().Name().Return("Whatever").Times(1)

	c.sent[1] = mockCall
	c.inFlight = 1

	// Append mutate response with a chunk in the middle missing
	response := []byte{6, 8, 1, 26, 2, 8, 38, 34, 0, 0, 0, 22,
		0, 0, 0, 4, 0, 4, 121, 111, 108, 111, 2, 99, 102, 115, 119, 97, 103, 0, 0, 0, 0, 0, 0,
		0, 0, 4, 109, 101, 111, 119}
	mockConn.EXPECT().Read(readBufSizeMatcher{l: 4}).Times(1).Return(4, nil).
		Do(func(buf []byte) { binary.BigEndian.PutUint32(buf, uint32(len(response))) })
	mockConn.EXPECT().Read(readBufSizeMatcher{l: len(response)}).Times(1).
		Return(len(response), nil).Do(func(buf []byte) { copy(buf, response) })
	mockConn.EXPECT().SetReadDeadline(time.Time{}).Times(1)
	expErrorPefix := "region.RetryableError: failed to decode the response: proto:"

	err := c.receive(mockConn)
	if err == nil || strings.HasPrefix(expErrorPefix, err.Error()) {
		t.Errorf("Expected error prefix %v, got %v", expErrorPefix, err)
	}

	res := <-result
	if err != res.Error {
		t.Errorf("Expected error %v, got %v", err, res.Error)
	}
}

type callWithCellBlocksError struct{ hrpc.Call }

func (cwcbe callWithCellBlocksError) DeserializeCellBlocks(proto.Message, []byte) (uint32, error) {
	return 0, errors.New("OOPS")
}

func TestReceiveDeserializeCellblocksError(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn: mockConn,
		done: make(chan struct{}),
		sent: make(map[uint32]hrpc.Call),
	}

	mockCall := mock.NewMockCall(ctrl)
	result := make(chan hrpc.RPCResult, 1)
	mockCall.EXPECT().ResultChan().Return(result).Times(1)
	mockCall.EXPECT().NewResponse().Return(&pb.MutateResponse{}).Times(1)
	mockCall.EXPECT().Context().Return(context.Background()).Times(1)
	mockCall.EXPECT().Name().Return("Get").Times(1)

	c.sent[1] = callWithCellBlocksError{mockCall}
	c.inFlight = 1

	// Append mutate response
	response := []byte{6, 8, 1, 26, 2, 8, 38, 6, 10, 4, 16, 1, 32, 0, 0, 0, 0, 34, 0, 0, 0, 22,
		0, 0, 0, 4, 0, 4, 121, 111, 108, 111, 2, 99, 102, 115, 119, 97, 103, 0, 0, 0, 0, 0, 0,
		0, 0, 4, 109, 101, 111, 119}
	mockConn.EXPECT().Read(readBufSizeMatcher{l: 4}).Times(1).Return(4, nil).
		Do(func(buf []byte) { binary.BigEndian.PutUint32(buf, uint32(len(response))) })
	mockConn.EXPECT().Read(readBufSizeMatcher{l: len(response)}).Times(1).
		Return(len(response), nil).Do(func(buf []byte) { copy(buf, response) })
	mockConn.EXPECT().SetReadDeadline(time.Time{}).Times(1)
	expError := errors.New("region.RetryableError: failed to decode the response: OOPS")

	err := c.receive(mockConn)
	if err == nil || err.Error() != expError.Error() {
		t.Errorf("Expected error %v, got %v", expError, err)
	}

	res := <-result
	if err != res.Error {
		t.Errorf("Expected error %v, got %v", err, res.Error)
	}
}

func TestUnexpectedSendError(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	queueSize := 1
	flushInterval := 10 * time.Millisecond
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  queueSize,
		flushInterval: flushInterval,
		logger:        slog.Default(),
	}
	go c.processRPCs()
	// define rpcs behaviour
	mockCall := mock.NewMockCall(ctrl)
	mockCall.EXPECT().ToProto().Return(nil).Times(1)
	mockCall.EXPECT().Context().Return(context.Background()).AnyTimes()
	mockCall.EXPECT().Description().AnyTimes()
	result := make(chan hrpc.RPCResult, 1)
	mockCall.EXPECT().ResultChan().Return(result).Times(1)
	mockCall.EXPECT().Name().Return("Whatever").Times(2)

	c.QueueRPC(mockCall)
	r := <-result
	expectedErr := "failed to marshal request: proto: Marshal called with nil"
	if err := r.Error; err == nil || err.Error() != expectedErr {
		t.Errorf("expected %q, got %v", expectedErr, err)
	}
	if len(c.sent) != 0 {
		t.Errorf("Expected all awaiting rpcs to be processed, %d left", len(c.sent))
	}
	// stop the go routine
	mockConn.EXPECT().Close()
	c.Close()
}

func TestProcessRPCs(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	tests := []struct {
		qsize      int
		interval   time.Duration
		ncalls     int
		minsent    int
		maxsent    int
		concurrent bool
	}{
		{qsize: 100000, interval: 30 * time.Millisecond, ncalls: 100,
			minsent: 1, maxsent: 1},
		{qsize: 2, interval: 1000 * time.Hour, ncalls: 100, minsent: 50, maxsent: 50},
		{qsize: 100, interval: 0 * time.Millisecond, ncalls: 1000,
			minsent: 1, maxsent: 1000, concurrent: true},
	}

	for i, tcase := range tests {
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			mockConn := mock.NewMockConn(ctrl)
			mockConn.EXPECT().Close()

			c := &client{
				conn:          mockConn,
				rpcs:          make(chan []hrpc.Call),
				done:          make(chan struct{}),
				sent:          make(map[uint32]hrpc.Call),
				rpcQueueSize:  tcase.qsize,
				flushInterval: tcase.interval,
				logger:        slog.Default(),
			}

			var wgProcessRPCs sync.WaitGroup
			wgProcessRPCs.Go(func() {
				c.processRPCs()
			})

			var sent int32
			var wgWrite sync.WaitGroup
			wgWrite.Add(tcase.minsent)
			mockConn.EXPECT().Write(gomock.Any()).MinTimes(tcase.minsent).
				MaxTimes(tcase.maxsent).Return(42, nil).Do(func(buf []byte) {
				if atomic.AddInt32(&sent, 1) <= int32(tcase.minsent) {
					wgWrite.Done() // test will timeout if didn't get at least minsent
				}
			})
			mockConn.EXPECT().SetReadDeadline(gomock.Any()).
				MinTimes(tcase.minsent).MaxTimes(tcase.maxsent)

			calls := make([]hrpc.Call, tcase.ncalls)
			for i := range calls {
				call, err := hrpc.NewGet(context.Background(), []byte("yolo"), []byte("swag"))
				if err != nil {
					t.Fatal(err)
				}
				call.SetRegion(reg0)
				calls[i] = call
			}

			if tcase.concurrent {
				var wg sync.WaitGroup
				for _, call := range calls {
					wg.Add(1)
					go func(call hrpc.Call) {
						c.QueueRPC(call)
						wg.Done()
					}(call)
				}
				wg.Wait()
			} else {
				for _, call := range calls {
					c.QueueRPC(call)
				}
			}

			wgWrite.Wait()

			c.Close()
			wgProcessRPCs.Wait()
			t.Log("num batches sent", sent)

			if f := int(c.inFlight); f < tcase.minsent || f > tcase.maxsent {
				t.Errorf("expected [%d:%d] in-flight rpcs, got %d",
					tcase.minsent, tcase.maxsent, c.inFlight)
			}
		})
	}
}

func TestRPCContext(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	queueSize := 10
	flushInterval := 1000 * time.Second
	mockConn := mock.NewMockConn(ctrl)
	mockConn.EXPECT().Close()
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  queueSize,
		flushInterval: flushInterval,
		logger:        slog.Default(),
	}

	mockConn.EXPECT().SetReadDeadline(gomock.Any()).Times(1)

	// queue rpc with background context
	mockCall := mock.NewMockCall(ctrl)
	mockCall.EXPECT().Name().Return("Get").Times(1)
	p, payload := mockRPCProto("yolo")
	mockCall.EXPECT().ToProto().Return(p).Times(1)
	mockCall.EXPECT().Context().Return(context.Background()).AnyTimes()
	mockCall.EXPECT().Description().AnyTimes()
	mockCall.EXPECT().ResultChan().Return(make(chan hrpc.RPCResult, 1)).Times(1)
	mockConn.EXPECT().Write(newRPCMatcher(payload)).Times(1).Return(14+len(payload), nil)
	c.QueueRPC(mockCall)

	ctxCancel, cancel := context.WithCancel(context.Background())
	cancel()
	callWithCancel := mock.NewMockCall(ctrl)
	callWithCancel.EXPECT().Context().Return(ctxCancel).AnyTimes()
	mockCall.EXPECT().Description().AnyTimes()
	// this shouldn't block
	c.QueueRPC(callWithCancel)

	if int(c.inFlight) != 1 {
		t.Errorf("expected %d in-flight rpcs, got %d", 1, c.inFlight)
	}
	// clean up
	c.Close()
}

type readBufSizeMatcher struct {
	l int
}

func (r readBufSizeMatcher) Matches(x any) bool {
	data, ok := x.([]byte)
	if !ok {
		return false
	}
	return len(data) == r.l
}

func (r readBufSizeMatcher) String() string {
	return fmt.Sprintf("buf size is equal to %d", r.l)
}

func TestSanity(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  1, // size one to skip sendBatch
		flushInterval: 1000 * time.Second,
		logger:        slog.Default(),
	}

	var wg sync.WaitGroup

	wg.Go(func() {
		c.processRPCs()
	})

	// using Append as it returns cellblocks
	app, err := hrpc.NewAppStr(context.Background(), "test1", "yolo",
		map[string]map[string][]byte{"cf": map[string][]byte{"swag": []byte("meow")}})
	if err != nil {
		t.Fatalf("Failed to create Get request: %s", err)
	}
	app.SetRegion(
		NewInfo(0, nil, []byte("test1"), []byte("test1,,lololololololololololo"), nil, nil))

	mockConn.EXPECT().Write(gomock.Any()).Times(2).Return(0, nil)
	mockConn.EXPECT().SetReadDeadline(gomock.Any()).Times(1)

	c.QueueRPC(app)

	response := []byte{6, 8, 1, 26, 2, 8, 38, 6, 10, 4, 16, 1, 32, 0, 0, 0, 0, 34, 0, 0, 0, 22,
		0, 0, 0, 4, 0, 4, 121, 111, 108, 111, 2, 99, 102, 115, 119, 97, 103, 0, 0, 0, 0, 0, 0,
		0, 0, 4, 109, 101, 111, 119}
	mockConn.EXPECT().Read(gomock.Any()).Times(1).Return(4, nil).
		Do(func(buf []byte) {
			binary.BigEndian.PutUint32(buf, uint32(len(response)))
		})
	mockConn.EXPECT().Read(gomock.Any()).Times(1).
		Return(len(response), nil).Do(func(buf []byte) {
		copy(buf, response)

		// stall the next read
		mockConn.EXPECT().Read(gomock.Any()).MaxTimes(1).
			Return(0, errors.New("closed")).Do(func(buf []byte) { <-c.done })
	})
	mockConn.EXPECT().SetReadDeadline(time.Time{}).Times(1)
	wg.Go(func() {
		c.receiveRPCs()
	})

	re := <-app.ResultChan()
	if re.Error != nil {
		t.Error(re.Error)
	}
	r, ok := re.Msg.(*pb.MutateResponse)
	if !ok {
		t.Fatalf("got unexpected type %T for response", r)
	}
	expResult := &pb.Result{
		AssociatedCellCount: proto.Int32(1),
		Stale:               proto.Bool(false),
		Cell: []*pb.Cell{
			&pb.Cell{
				Row:       []byte("yolo"),
				Family:    []byte("cf"),
				Qualifier: []byte("swag"),
				Value:     []byte("meow"),
				CellType:  pb.CellType_PUT.Enum(),
				Timestamp: proto.Uint64(0),
			},
		},
	}
	if !proto.Equal(expResult, r.Result) {
		t.Errorf("expected %v, got %v", expResult, r.Result)
	}
	if int(c.inFlight) != 0 {
		t.Errorf("expected %d in-flight rpcs, got %d", 0, c.inFlight)
	}

	mockConn.EXPECT().Close().Times(1)
	c.Close()
	wg.Wait()
}

func TestSanityCompressor(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn:          mockConn,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  1, // size one to skip sendBatch
		flushInterval: 1000 * time.Second,
		compressor:    &compressor{Codec: mockCodec{}},
		logger:        slog.Default(),
	}

	var wg sync.WaitGroup

	wg.Go(func() {
		c.processRPCs()
	})

	// using Append as it returns cellblocks
	app, err := hrpc.NewAppStr(context.Background(), "test1", "yolo",
		map[string]map[string][]byte{"cf": map[string][]byte{"swag": []byte("meow")}})
	if err != nil {
		t.Fatalf("Failed to create Get request: %s", err)
	}
	app.SetRegion(
		NewInfo(0, nil, []byte("test1"), []byte("test1,,lololololololololololo"), nil, nil))

	compressedCellblocks := "\x00\x00\x00&" +
		"\x00\x00\x00\n\x00\x00\x00\"\x00\x00\x00\x16\x00\x00" +
		"\x00\x00\x00\n\x00\x04\x00\x04yolo\x02c" +
		"\x00\x00\x00\nfswag\u007f\xff\xff\xff\xff" +
		"\x00\x00\x00\b\xff\xff\xff\x04meow"

	mockConn.EXPECT().Write([]byte("\x00\x00\x00}\x10\b\x01\x1a\x06Mutate \x01*\x02\b:1\n!"+
		"\b\x01\x12\x1dtest1,,lololololololololololo\x12\f\n\x04yolo\x10\x000\x00@\x01")).Return(
		71, nil)
	mockConn.EXPECT().Write([]byte(compressedCellblocks)).Return(58, nil)
	mockConn.EXPECT().SetReadDeadline(gomock.Any())

	c.QueueRPC(app)

	header := &pb.ResponseHeader{
		CallId: proto.Uint32(1),
		CellBlockMeta: &pb.CellBlockMeta{
			Length: proto.Uint32(58),
		},
	}

	mutate := &pb.MutateResponse{
		Result: &pb.Result{
			AssociatedCellCount: proto.Int32(1),
			Stale:               proto.Bool(false),
		},
	}

	var response []byte
	response = protowire.AppendVarint(response, uint64(proto.Size(header)))
	response, err = proto.MarshalOptions{}.MarshalAppend(response, header)
	if err != nil {
		t.Fatal(err)
	}
	response = protowire.AppendVarint(response, uint64(proto.Size(mutate)))
	response, err = proto.MarshalOptions{}.MarshalAppend(response, mutate)
	if err != nil {
		t.Fatal(err)
	}

	response = append(response, []byte(compressedCellblocks)...)
	mockConn.EXPECT().Read(gomock.Any()).Times(1).Return(4, nil).
		Do(func(buf []byte) {
			binary.BigEndian.PutUint32(buf, uint32(len(response)))
		})
	mockConn.EXPECT().Read(gomock.Any()).Times(1).
		Return(len(response), nil).Do(func(buf []byte) {
		copy(buf, response)

		// stall the next read
		mockConn.EXPECT().Read(gomock.Any()).MaxTimes(1).
			Return(0, errors.New("closed")).Do(func(buf []byte) { <-c.done })
	})
	mockConn.EXPECT().SetReadDeadline(time.Time{}).Times(1)
	wg.Go(func() {
		c.receiveRPCs()
	})

	re := <-app.ResultChan()
	if re.Error != nil {
		t.Error(re.Error)
	}
	r, ok := re.Msg.(*pb.MutateResponse)
	if !ok {
		t.Fatalf("got unexpected type %T for response", r)
	}
	expResult := &pb.Result{
		AssociatedCellCount: proto.Int32(1),
		Stale:               proto.Bool(false),
		Cell: []*pb.Cell{
			&pb.Cell{
				Row:       []byte("yolo"),
				Family:    []byte("cf"),
				Qualifier: []byte("swag"),
				Value:     []byte("meow"),
				CellType:  pb.CellType_PUT.Enum(),
				Timestamp: proto.Uint64(math.MaxInt64),
			},
		},
	}
	if !proto.Equal(expResult, r.Result) {
		t.Errorf("expected %v, got %v", expResult, r.Result)
	}
	if int(c.inFlight) != 0 {
		t.Errorf("expected %d in-flight rpcs, got %d", 0, c.inFlight)
	}

	mockConn.EXPECT().Close().Times(1)
	c.Close()
	wg.Wait()
}

func BenchmarkSendBatchMemory(b *testing.B) {
	ctrl := test.NewController(b)
	defer ctrl.Finish()
	mockConn := mock.NewMockConn(ctrl)
	c := &client{
		conn: mockConn,
		rpcs: make(chan []hrpc.Call),
		done: make(chan struct{}),
		sent: make(map[uint32]hrpc.Call),
		// queue size is 1 so that all QueueRPC calls trigger sendBatch,
		// and buffer slice reset
		rpcQueueSize:  1,
		flushInterval: 1000 * time.Second,
		logger:        slog.Default(),
	}

	var wgWrites sync.WaitGroup
	ctx := context.Background()
	mockCall := mock.NewMockCall(ctrl)
	mockCall.EXPECT().Name().Return("Get").AnyTimes()
	p, _ := mockRPCProto("rpc")
	mockCall.EXPECT().ToProto().Return(p).AnyTimes()
	mockCall.EXPECT().Context().Return(ctx).AnyTimes()
	mockConn.EXPECT().Write(gomock.Any()).AnyTimes().Return(0, nil).Do(func(buf []byte) {
		wgWrites.Done()
	})
	mockConn.EXPECT().SetReadDeadline(gomock.Any()).AnyTimes()

	go c.processRPCs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		for range 100 {
			wgWrites.Add(1)
			c.QueueRPC(mockCall)
		}
		wgWrites.Wait()
	}
	// we don't care about cleaning up
}

func BenchmarkSetReadDeadline(b *testing.B) {
	l, err := net.Listen("tcp", "localhost:0")
	if err != nil {
		b.Fatal(err)
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		conn, err := l.Accept()
		if err != nil {
			b.Error(err)
		}
		wg.Done()
		conn.Close()
	}()

	conn, err := net.Dial("tcp", l.Addr().String())
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := conn.SetReadDeadline(time.Now().Add(DefaultReadTimeout)); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()

	conn.Close()
	l.Close()
	wg.Wait()
}

func TestBuffer(t *testing.T) {
	size := 42
	b := newBuffer(size)
	if cap(b) < size {
		t.Fatalf("Excpected cap >= %d, got %d", size, cap(b))
	}
	if len(b) != size {
		t.Fatalf("Excpected len %d, got %d", size, len(b))
	}
	freeBuffer(b)

	size = 40
	b = newBuffer(size)
	if cap(b) < size {
		t.Fatalf("Excpected cap >= %d, got %d", size, cap(b))
	}
	if len(b) != size {
		t.Fatalf("Excpected len %d, got %d", size, len(b))
	}
	freeBuffer(b)

	size = 45
	b = newBuffer(size)
	if cap(b) < size {
		t.Fatalf("Excpected cap >= %d, got %d", size, cap(b))
	}
	if len(b) != size {
		t.Fatalf("Excpected len %d, got %d", size, len(b))
	}
	freeBuffer(b)
}

func TestMarshalJSON(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	var localAddr net.Addr
	var remoteAddr net.Addr
	var id uint32 = 111
	tcp := "tcp"
	localIp := []byte("172.16.254.1")
	remoteIp := []byte("10.16.254.1")
	localAddr = &net.TCPAddr{IP: localIp, Port: 0, Zone: "testZone"}
	remoteAddr = &net.TCPAddr{IP: remoteIp, Port: 0, Zone: "testZone"}

	mockConn := mock.NewMockConn(ctrl)
	mockConn.EXPECT().LocalAddr().Return(localAddr)
	mockConn.EXPECT().RemoteAddr().Return(remoteAddr)
	c := &client{
		conn:          mockConn,
		addr:          "testRegionServerAddress",
		ctype:         RegionClient,
		rpcs:          make(chan []hrpc.Call),
		done:          make(chan struct{}),
		sent:          make(map[uint32]hrpc.Call),
		rpcQueueSize:  1, // size one to skip sendBatch
		flushInterval: 1000 * time.Second,
		compressor:    &compressor{Codec: mockCodec{}},
		id:            id,
	}

	jsonVal, err := c.MarshalJSON()

	if err != nil {
		t.Fatalf("Did not expect Error to be thrown: %v", err)
	}

	var jsonUnMarshal map[string]any
	err = json.Unmarshal(jsonVal, &jsonUnMarshal)

	if err != nil {
		t.Fatalf("Error while unmarshalling JSON, %v", err)
	}

	actualLocalAddr := jsonUnMarshal["ConnectionLocalAddress"].(map[string]any)
	actualRemoteAddr := jsonUnMarshal["ConnectionRemoteAddress"].(map[string]any)

	assert.Equal(t, tcp, actualLocalAddr["Network"])
	assert.Equal(t, tcp, actualRemoteAddr["Network"])
	assert.Equal(t, string(RegionClient), jsonUnMarshal["ClientType"])
	assert.Equal(t, float64(0), jsonUnMarshal["InFlight"])
	assert.Equal(t, float64(id), jsonUnMarshal["Id"])

}

func TestMarshalJSONNilValues(t *testing.T) {
	ctrl := test.NewController(t)
	defer ctrl.Finish()

	c := &client{
		conn: nil,
		rpcs: nil,
		done: nil,
		sent: nil,
	}

	_, err := c.MarshalJSON()
	if err != nil {
		t.Fatalf("Did not expect Error to be thrown: %v", err)
	}
}

func TestScanConcurrencyControl(t *testing.T) {
	// Create a client with scan concurrency control enabled
	done := make(chan struct{})
	defer close(done)

	// Create token bucket with capacity of 1
	tokenBucket := newTokenBucket(1, done)

	c := &client{
		sent:            make(map[uint32]hrpc.Call),
		scanTokenBucket: tokenBucket,
		logger:          slog.Default(),
	}

	ctx := context.Background()

	// Create first scan request
	scan1, err := hrpc.NewScanRange(ctx, []byte("table"), []byte("start"), []byte("stop"))
	if err != nil {
		t.Fatal(err)
	}

	// Create second scan request
	scan2, err := hrpc.NewScanRange(ctx, []byte("table"), []byte("start"), []byte("stop"))
	if err != nil {
		t.Fatal(err)
	}

	// Register first scan - should succeed immediately since we have 1 token
	id1, err := c.registerRPC(scan1)
	if err != nil {
		t.Fatalf("First scan registration should succeed, got error: %v", err)
	}

	// Channel to track when the second registration starts and completes
	registrationStarted := make(chan struct{})
	registrationCompleted := make(chan struct{})

	var id2 uint32
	var registerErr error

	// Start goroutine to register second scan
	go func() {
		close(registrationStarted)
		id2, registerErr = c.registerRPC(scan2)
		close(registrationCompleted)
	}()

	// Wait for the registration to start
	<-registrationStarted

	// Give the registration some time to potentially complete if it wasn't blocking
	select {
	case <-registrationCompleted:
		t.Fatal("Second scan registration should be blocked")
	default:
	}

	// Now unregister the first scan to free up a token
	rpc := c.unregisterRPC(id1)
	if rpc != scan1 {
		t.Fatalf("Expected to get back scan1, got %v", rpc)
	}

	// The second registration should now complete
	<-registrationCompleted

	// Good - registration unblocked
	if registerErr != nil {
		t.Fatalf("Second scan registration failed: %v", registerErr)
	}
	if id2 == 0 {
		t.Fatal("Second scan registration should have assigned a non-zero ID")
	}

	// Clean up - unregister the second scan
	rpc2 := c.unregisterRPC(id2)
	if rpc2 != scan2 {
		t.Fatalf("Expected to get back scan2, got %v", rpc2)
	}

	// Verify that we can register a new scan again (token should be available)
	scan3, err := hrpc.NewScanRange(ctx, []byte("table"), []byte("start"), []byte("stop"))
	if err != nil {
		t.Fatal(err)
	}

	id3, err := c.registerRPC(scan3)
	if err != nil {
		t.Fatalf("Third scan registration should succeed after cleanup, got error: %v", err)
	}

	// Clean up
	c.unregisterRPC(id3)
}

func TestScannerBypassesConcurrencyControl(t *testing.T) {
	for _, tc := range []struct {
		name   string
		option func(hrpc.Call) error
	}{
		{"close", hrpc.CloseScanner()},
		{"renew", hrpc.RenewalScan()},
		{"priority", hrpc.Priority(5)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan struct{})
			defer close(done)
			bucket := newTokenBucket(1, done)
			c := &client{
				sent:            make(map[uint32]hrpc.Call),
				scanTokenBucket: bucket,
			}
			if !bucket.tryTake() {
				t.Fatal("could not fill scan token bucket")
			}
			scan, err := hrpc.NewScanRange(t.Context(), []byte("table"), []byte("start"), nil,
				hrpc.ScannerID(1), tc.option)
			if err != nil {
				t.Fatal(err)
			}
			id, err := c.registerRPC(scan)
			if err != nil {
				t.Fatal(err)
			}
			if got := c.unregisterRPC(id); got != scan {
				t.Fatal(err)
			}
			if bucket.tryTake() {
				t.Fatal("maintenance request released another request's token")
			}
			bucket.release()

			// Unregistering with an empty bucket must not release an unacquired token.
			id, err = c.registerRPC(scan)
			if err != nil {
				t.Fatal(err)
			}
			if !bucket.tryTake() {
				t.Fatal("maintenance request acquired a scan token")
			}
			bucket.release()
			c.unregisterRPC(id)
		})
	}
}

func TestScanConcurrencyControlSetCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		done := make(chan struct{})
		defer close(done)
		c := &client{
			sent:            make(map[uint32]hrpc.Call),
			scanTokenBucket: newTokenBucket(1, done),
		}
		c.scanTokenBucket.setCapacity(0)
		scan, err := hrpc.NewScanRange(context.Background(),
			[]byte("table"), []byte("start"), []byte("stop"))
		if err != nil {
			t.Fatal(err)
		}

		var id uint32
		var registerErr error
		registered := false
		go func() {
			id, registerErr = c.registerRPC(scan)
			registered = true
		}()
		synctest.Wait()
		if registered {
			t.Fatal("scan registration should block at zero capacity")
		}

		// Increasing bucket capacity should unblock registration through the client.
		c.scanTokenBucket.setCapacity(1)
		synctest.Wait()
		if !registered {
			t.Fatal("scan registration should complete after increasing capacity")
		}
		if registerErr != nil {
			t.Fatal(registerErr)
		}
		if c.sent[id] != scan {
			t.Fatal("scan was not registered in the client")
		}
		c.unregisterRPC(id)
	})
}

func TestRegisterRPCTokenBucketClosedReturnsClientClosed(t *testing.T) {
	tcs := []struct {
		name   string
		newRPC func(context.Context) (hrpc.Call, error)
	}{
		{
			name: "scan",
			newRPC: func(ctx context.Context) (hrpc.Call, error) {
				return hrpc.NewScanRange(ctx, []byte("table"), []byte("start"), []byte("stop"))
			},
		},
		{
			name: "batch",
			newRPC: func(context.Context) (hrpc.Call, error) {
				return &multi{}, nil
			},
		},
	}

	for _, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan struct{})
			tokenBucket := newTokenBucket(1, done)
			tokenBucket.setCapacity(0)
			close(done)

			c := &client{
				sent:                     make(map[uint32]hrpc.Call),
				scanTokenBucket:          tokenBucket,
				batchRequestsTokenBucket: tokenBucket,
				logger:                   slog.Default(),
			}
			rpc, err := tc.newRPC(context.Background())
			if err != nil {
				t.Fatal(err)
			}

			id, err := c.registerRPC(rpc)
			if err != ErrClientClosed {
				t.Fatalf("expected %v, got %v", ErrClientClosed, err)
			}
			if id != 0 {
				t.Fatalf("expected ID 0, got %d", id)
			}
			if len(c.sent) != 0 {
				t.Fatalf("expected no registered RPCs, got %d", len(c.sent))
			}
		})
	}
}

func TestMarshalProtoHeaderAttributes(t *testing.T) {
	tcs := []struct {
		name       string
		attributes map[string][]byte
	}{
		{
			name:       "no attributes",
			attributes: map[string][]byte{},
		},
		{
			name: "single attribute",
			attributes: map[string][]byte{
				"someHeaderAttribute": []byte("42"),
			},
		},
		{
			name: "multiple attributes",
			attributes: map[string][]byte{
				"someHeaderAttribute":           []byte("42"),
				"anotherAwesomeHeaderAttribute": []byte("43"),
			},
		},
	}

	ctx := context.Background()
	reg := NewInfo(0, nil, []byte("table"), []byte("table,,xyz.abc."), nil, nil)

	for i, tc := range tcs {
		t.Run(tc.name, func(t *testing.T) {
			opts := make([]func(hrpc.Call) error, 0, len(tc.attributes))
			for k, v := range tc.attributes {
				opts = append(opts, hrpc.HeaderAttribute(k, v))
			}
			get, err := hrpc.NewGetStr(ctx, "table", "key", opts...)
			if err != nil {
				t.Fatal(err)
			}
			get.SetRegion(reg)
			request := get.ToProto()
			b, err := marshalProto(get, uint32(i+1), request, 0)
			if err != nil {
				t.Fatalf("marshalProto: %v", err)
			}
			hdr := decodeHeader(t, b)
			got := make(map[string][]byte, len(hdr.GetAttribute()))
			for _, pair := range hdr.GetAttribute() {
				got[pair.GetName()] = pair.GetValue()
			}
			if !reflect.DeepEqual(got, tc.attributes) {
				t.Errorf("header attributes mismatch:\n got  %v\n want %v", got, tc.attributes)
			}
		})
	}
}

// Don't have an unmarshal function because HBase is unmarshalling
func decodeHeader(t *testing.T, b []byte) *pb.RequestHeader {
	t.Helper()
	if len(b) < 4 {
		t.Fatalf("buffer too short: %d bytes", len(b))
	}
	b = b[4:] // skip 4-byte prefix

	headerSize, n := protowire.ConsumeVarint(b)
	if n < 0 {
		t.Fatalf("invalid varint for header size")
	}
	b = b[n:]

	var hdr pb.RequestHeader
	if err := proto.Unmarshal(b[:headerSize], &hdr); err != nil {
		t.Fatalf("unmarshal RequestHeader: %v", err)
	}
	return &hdr
}

func BenchmarkSendScanRequest(b *testing.B) {
	var (
		table    = []byte("table")
		startRow = []byte("startRow")
		stopRow  = []byte("stopRow")
	)
	b.Run("NewScan", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			_, err := hrpc.NewScanRange(context.Background(), table, startRow, stopRow)
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	s, err := hrpc.NewScanRange(context.Background(), table, startRow, stopRow)
	if err != nil {
		b.Fatal(err)
	}
	s.SetRegion(
		NewInfo(0, nil, []byte("reg0"),
			[]byte("reg0,,1234567890042.56f833d5569a27c7a43fbf547b4924a4."), nil, nil))
	b.Run("ToProto", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			s.ToProto()
		}
	})

	request := s.ToProto()
	b.Run("marshalProto", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			marshalProto(s, 42, request, 0)
		}
	})
}

func makeResponse(callID uint32, response proto.Message, cellblocks []byte,
	compressor *compressor) []byte {
	b := make([]byte, 4) // Reserve 4 bytes for size
	header := &pb.ResponseHeader{
		CallId: proto.Uint32(callID),
	}
	if len(cellblocks) > 0 {
		if compressor != nil {
			cellblocks = compressor.compressCellblocks(
				net.Buffers{cellblocks}, uint32(len(cellblocks)))
		}

		header.CellBlockMeta = &pb.CellBlockMeta{Length: proto.Uint32(uint32(len(cellblocks)))}
	}

	b = protowire.AppendVarint(b, uint64(proto.Size(header)))
	var err error
	b, err = proto.MarshalOptions{}.MarshalAppend(b, header)
	if err != nil {
		panic(err)
	}

	b = protowire.AppendVarint(b, uint64(proto.Size(response)))
	b, err = proto.MarshalOptions{}.MarshalAppend(b, response)
	if err != nil {
		panic(err)
	}

	b = append(b, cellblocks...)

	// Put the final size in the first 4 bytes
	binary.BigEndian.PutUint32(b[:4], uint32(len(b)-4))
	return b
}

func cellblockLen(rowLen, familyLen, qualifierLen, valueLen int) int {
	keyLength := 2 + rowLen + 1 + familyLen + qualifierLen + 8 + 1
	keyValueLength := 4 + 4 + keyLength + valueLen
	return 4 + keyValueLength
}

// Copied from hrpc/mutate.go
func appendCellblock(row []byte, family, qualifier string, value []byte, ts uint64, typ byte,
	cbs []byte) []byte {
	// cellblock layout:
	//
	// Header:
	// 4 byte length of key + value
	// 4 byte length of key
	// 4 byte length of value
	//
	// Key:
	// 2 byte length of row
	// <row>
	// 1 byte length of row family
	// <family>
	// <qualifier>
	// 8 byte timestamp
	// 1 byte type
	//
	// Value:
	// <value>
	keylength := 2 + len(row) + 1 + len(family) + len(qualifier) + 8 + 1
	valuelength := len(value)

	keyvaluelength := 4 + 4 + keylength + valuelength
	i := len(cbs)
	cbs = append(cbs, make([]byte,
		cellblockLen(len(row), len(family), len(qualifier), len(value)))...)

	// Header:
	binary.BigEndian.PutUint32(cbs[i:], uint32(keyvaluelength))
	i += 4
	binary.BigEndian.PutUint32(cbs[i:], uint32(keylength))
	i += 4
	binary.BigEndian.PutUint32(cbs[i:], uint32(valuelength))
	i += 4

	// Key:
	binary.BigEndian.PutUint16(cbs[i:], uint16(len(row)))
	i += 2
	i += copy(cbs[i:], row)
	cbs[i] = byte(len(family))
	i++
	i += copy(cbs[i:], family)
	i += copy(cbs[i:], qualifier)
	binary.BigEndian.PutUint64(cbs[i:], ts)
	i += 8
	cbs[i] = typ
	i++

	// Value:
	copy(cbs[i:], value)

	return cbs
}

type fakeConn struct {
	net.Conn
}

func (fakeConn) SetReadDeadline(t time.Time) error { return nil }

func BenchmarkReceive(b *testing.B) {
	benchmark := func(c *client, reader *bytes.Reader, resp []byte,
		call hrpc.Call) func(*testing.B) {
		return func(b *testing.B) {
			b.ReportAllocs()
			for range b.N {
				// Set read buffer to the encoded response
				reader.Reset(resp)
				// Put the RPC in the sent map so that it can be found by
				// receive
				c.sent[1] = call
				if err := c.receive(reader); err != nil {
					b.Fatal(err)
				}
				// Consume the result so that this same request can be
				// reused on the next iteration
				<-call.ResultChan()
			}
		}
	}

	c := &client{
		conn:       fakeConn{},
		sent:       make(map[uint32]hrpc.Call),
		compressor: &compressor{snappy.New()},
	}
	reader := bytes.NewReader(nil)

	scan, err := hrpc.NewScanStr(context.Background(), "table")
	if err != nil {
		b.Fatal(err)
	}

	cell := appendCellblock(
		bytes.Repeat([]byte("0123456789"), 5), // 50-byte key
		"f",
		string(bytes.Repeat([]byte("9876543210"), 2)), // 20-byte qualifier
		bytes.Repeat([]byte("abcdefghij"), 20),        // 200-byte value
		17356887651735688765,
		byte(pb.CellType_PUT),
		nil)

	scanResponse := &pb.ScanResponse{
		// TODO: Should this be 1 result with cellCount cells, or
		// cellCount results each with 1 cell?
		CellsPerResult:       []uint32{uint32(1)},
		PartialFlagPerResult: []bool{false},
	}
	resp := makeResponse(1, scanResponse, cell, c.compressor)
	b.Run("scanSmall", benchmark(c, reader, resp, scan))

	const twoHunderedKiB = 200 * 1024
	cellCount200KB := twoHunderedKiB / len(cell)
	cells200KB := bytes.Repeat(cell, cellCount200KB)

	b.Logf("200KB Cell Count: %d", cellCount200KB)

	scanResponse200KB := &pb.ScanResponse{
		// TODO: Should this be 1 result with cellCount cells, or
		// cellCount results each with 1 cell?
		CellsPerResult:       []uint32{uint32(cellCount200KB)},
		PartialFlagPerResult: []bool{false},
	}
	resp = makeResponse(1, scanResponse200KB, cells200KB, c.compressor)

	b.Run("scanResult200KBCellBlocks", benchmark(c, reader, resp, scan))

	const twoMiB = 2 * 1024 * 1024
	cellCount2MB := twoMiB / len(cell)
	cells2MB := bytes.Repeat(cell, cellCount2MB)

	b.Logf("2MB Cell Count: %d", cellCount2MB)

	scanResponse2MB := &pb.ScanResponse{
		// TODO: Should this be 1 result with cellCount cells, or
		// cellCount results each with 1 cell?
		CellsPerResult:       []uint32{uint32(cellCount2MB)},
		PartialFlagPerResult: []bool{false},
	}
	resp = makeResponse(1, scanResponse2MB, cells2MB, c.compressor)

	b.Run("scanResult2MBCellBlocks", benchmark(c, reader, resp, scan))

	put, err := hrpc.NewPutStr(context.Background(), "table", "key",
		map[string]map[string][]byte{"cf": {"a": []byte("1")}})
	if err != nil {
		b.Fatal(err)
	}
	// Simple puts have an empty response
	resp = makeResponse(1, &pb.MutateResponse{}, nil, nil)

	b.Run("mutate", benchmark(c, reader, resp, put))

	multi := newMulti(100)
	multiResp := &pb.MultiResponse{
		RegionActionResult: []*pb.RegionActionResult{{}},
	}
	calls := make([]hrpc.Call, 0, 100)
	for i := range 100 {
		put, err := hrpc.NewPutStr(context.Background(), "table", "key",
			map[string]map[string][]byte{"cf": {"a": []byte("1")}})
		if err != nil {
			b.Fatal(err)
		}
		calls = append(calls, put)

		multiResp.RegionActionResult[0].ResultOrException = append(
			multiResp.RegionActionResult[0].ResultOrException,
			&pb.ResultOrException{
				Index:  proto.Uint32(uint32(i + 1)),
				Result: &pb.Result{},
			},
		)
	}

	multi.add(calls)
	resp = makeResponse(1, multiResp, nil, nil)

	b.Run("multiMutate100", func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			reader.Reset(resp)
			if multi.len() != 100 {
				b.Fatalf("unexpected len: %d", multi.len())
			}
			c.sent[1] = multi
			if err := c.receive(reader); err != nil {
				b.Fatal(err)
			}
			// Consume the results so that this same request can
			// be reused on the next iteration
			for _, c := range calls {
				<-c.ResultChan()
			}
			// Need to do this on every iteration because
			// returnResults on a multi resets the fields of multi
			multi.add(calls)
		}
	})
}
