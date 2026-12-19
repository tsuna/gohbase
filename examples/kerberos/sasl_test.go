// Copyright (C) 2026 The GoHBase Authors. All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package main

import (
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"testing"
)

func TestAuthenticatedConn(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	conn := &authenticatedConn{Conn: client}
	if _, err := conn.Write([]byte(kerberosPreamble)); err == nil {
		t.Fatal("accepted an unexpected preamble")
	}
	target := []byte("header")
	got := make([]byte, len(target))
	read := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(server, got)
		read <- err
	}()

	firstWrite := append([]byte(simplePreamble), target...)
	if n, err := conn.Write(firstWrite); err != nil || n != len(firstWrite) {
		t.Fatalf("write returned (%d, %v), want (%d, nil)", n, err, len(firstWrite))
	}
	if err := <-read; err != nil || !bytes.Equal(got, target) {
		t.Fatalf("received (%q, %v), want (%q, nil)", got, err, target)
	}
}

func TestReceiveTokenRejectsInvalidLengths(t *testing.T) {
	for _, size := range []int32{-88, maxTokenSize + 1} {
		var wire bytes.Buffer
		if err := binary.Write(&wire, binary.BigEndian, [2]int32{0, size}); err != nil {
			t.Fatal(err)
		}
		if _, err := receiveToken(&wire); err == nil {
			t.Fatalf("accepted token length %d", size)
		}
	}
}
