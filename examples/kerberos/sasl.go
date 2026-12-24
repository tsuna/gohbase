// Copyright (C) 2026 The GoHBase Authors. All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package main

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"

	"github.com/jcmturner/gokrb5/v8/client"
	"github.com/jcmturner/gokrb5/v8/crypto"
	"github.com/jcmturner/gokrb5/v8/gssapi"
	"github.com/jcmturner/gokrb5/v8/iana/flags"
	"github.com/jcmturner/gokrb5/v8/iana/keyusage"
	"github.com/jcmturner/gokrb5/v8/messages"
	"github.com/jcmturner/gokrb5/v8/spnego"
	"github.com/jcmturner/gokrb5/v8/types"
)

const (
	simplePreamble   = "HBas\x00\x50"
	kerberosPreamble = "HBas\x00\x51"
	authentication   = 1
	maxTokenSize     = 1 << 20
)

// authenticate implements the HBase-framed GSSAPI exchange from RFC 4752.
func authenticate(
	conn io.ReadWriter, krb *client.Client, ticket messages.Ticket, key types.EncryptionKey,
) error {
	request, err := spnego.NewKRB5TokenAPREQ(krb, ticket, key,
		[]int{gssapi.ContextFlagMutual, gssapi.ContextFlagInteg},
		[]int{flags.APOptionMutualRequired})
	if err != nil {
		return err
	}
	if err := request.APReq.DecryptAuthenticator(key); err != nil {
		return err
	}
	encoded, err := request.Marshal()
	if err != nil {
		return err
	}
	if _, err := io.WriteString(conn, kerberosPreamble); err != nil {
		return err
	}
	if err := sendToken(conn, encoded); err != nil {
		return err
	}

	reply, err := receiveToken(conn)
	if err != nil {
		return err
	}
	var token spnego.KRB5Token
	if err := token.Unmarshal(reply); err != nil {
		return err
	}
	if !token.IsAPRep() {
		return errors.New("expected a Kerberos mutual authentication reply")
	}
	plaintext, err := crypto.DecryptEncPart(token.APRep.EncPart, key, keyusage.AP_REP_ENCPART)
	if err != nil {
		return err
	}
	var mutual messages.EncAPRepPart
	if err := mutual.Unmarshal(plaintext); err != nil {
		return err
	}
	authenticator := request.APReq.Authenticator
	if !mutual.CTime.Equal(authenticator.CTime) || mutual.Cusec != authenticator.Cusec {
		return errors.New("Kerberos mutual authentication timestamp mismatch")
	}

	// The empty initiator token advances HBase to SASL security-layer negotiation.
	if err := sendToken(conn, nil); err != nil {
		return err
	}
	challenge, err := receiveToken(conn)
	if err != nil {
		return err
	}
	response, err := selectAuthentication(challenge, authenticator.SeqNumber, key, mutual.Subkey)
	if err != nil {
		return err
	}
	return sendToken(conn, response)
}

func selectAuthentication(
	challenge []byte, sequence int64, key, subkey types.EncryptionKey,
) ([]byte, error) {
	const sealed, acceptorSubkey = 2, 4
	var offer gssapi.WrapToken
	if err := offer.Unmarshal(challenge, true); err != nil {
		return nil, err
	}
	if offer.Flags&sealed != 0 || len(offer.Payload) != 4 {
		return nil, errors.New("expected an unsealed four-byte SASL security-layer offer")
	}

	// RFC 4121 permits the acceptor to right-rotate the payload and checksum.
	body := challenge[gssapi.HdrLen:]
	if rotation := int(offer.RRC) % len(body); rotation != 0 {
		unrotated := append(bytes.Clone(body[rotation:]), body[:rotation]...)
		offer.Payload = unrotated[:4]
		offer.CheckSum = unrotated[4:]
	}
	if offer.Flags&acceptorSubkey != 0 {
		key = subkey
	}
	if valid, err := offer.Verify(key, keyusage.GSSAPI_ACCEPTOR_SEAL); !valid {
		return nil, fmt.Errorf("verify SASL security-layer offer: %w", err)
	}
	if offer.Payload[0]&authentication == 0 {
		return nil, errors.New("HBase must offer hbase.rpc.protection=authentication")
	}

	etype, err := crypto.GetEtype(key.KeyType)
	if err != nil {
		return nil, err
	}
	response := gssapi.WrapToken{
		Flags:     offer.Flags & acceptorSubkey,
		EC:        uint16(etype.GetHMACBitLength() / 8),
		SndSeqNum: uint64(sequence),
		Payload:   []byte{authentication, 0, 0, 0},
	}
	if err := response.SetCheckSum(key, keyusage.GSSAPI_INITIATOR_SEAL); err != nil {
		return nil, err
	}
	return response.Marshal()
}

func sendToken(w io.Writer, token []byte) error {
	if err := binary.Write(w, binary.BigEndian, int32(len(token))); err != nil {
		return err
	}
	if len(token) == 0 {
		return nil
	}
	_, err := w.Write(token)
	return err
}

func receiveToken(r io.Reader) ([]byte, error) {
	var status, size int32
	if err := binary.Read(r, binary.BigEndian, &status); err != nil {
		return nil, err
	}
	if status != 0 {
		return nil, fmt.Errorf("HBase SASL failed with status %d", status)
	}
	if err := binary.Read(r, binary.BigEndian, &size); err != nil {
		return nil, err
	}
	if size < 0 || size > maxTokenSize {
		return nil, fmt.Errorf("invalid HBase SASL token length %d", size)
	}
	token := make([]byte, size)
	_, err := io.ReadFull(r, token)
	return token, err
}

type authenticatedConn struct {
	net.Conn
	sentHeader bool
}

func (c *authenticatedConn) Write(p []byte) (int, error) {
	if c.sentHeader {
		return c.Conn.Write(p)
	}
	// The dialer sent the Kerberos preamble before SASL. Keep gohbase's protobuf header.
	if !bytes.HasPrefix(p, []byte(simplePreamble)) {
		return 0, errors.New("expected gohbase's simple-auth preamble")
	}
	c.sentHeader = true
	n, err := c.Conn.Write(p[len(simplePreamble):])
	return len(simplePreamble) + n, err
}
