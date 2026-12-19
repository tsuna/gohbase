// Copyright (C) 2026 The GoHBase Authors. All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"strings"
	"time"

	"github.com/jcmturner/gokrb5/v8/client"
	"github.com/jcmturner/gokrb5/v8/config"
	"github.com/jcmturner/gokrb5/v8/keytab"
	"github.com/tsuna/gohbase"
	"github.com/tsuna/gohbase/hrpc"
)

func main() {
	zk := flag.String("zk", "", "ZooKeeper quorum")
	principal := flag.String("principal", "", "client Kerberos principal (user@REALM)")
	ktPath := flag.String("keytab", "", "client keytab path")
	confPath := flag.String("krb5-conf", "/etc/krb5.conf", "Kerberos configuration path")
	table := flag.String("table", "", "table to read")
	row := flag.String("row", "", "row key to read")
	flag.Parse()

	if *zk == "" || *principal == "" || *ktPath == "" || *table == "" || *row == "" {
		flag.Usage()
		log.Fatal("zk, principal, keytab, table and row are required")
	}
	if err := get(*zk, *principal, *ktPath, *confPath, *table, *row); err != nil {
		log.Fatal(err)
	}
}

func get(zk, principal, ktPath, confPath, table, row string) error {
	user, realm, ok := strings.Cut(principal, "@")
	if !ok || user == "" || realm == "" {
		return fmt.Errorf("client principal must have the form user@REALM")
	}
	conf, err := config.Load(confPath)
	if err != nil {
		return fmt.Errorf("load Kerberos configuration: %w", err)
	}
	kt, err := keytab.Load(ktPath)
	if err != nil {
		return fmt.Errorf("load client keytab: %w", err)
	}
	krb := client.NewWithKeytab(user, realm, kt, conf)
	defer krb.Destroy()
	if err := krb.Login(); err != nil {
		return fmt.Errorf("Kerberos login: %w", err)
	}

	hbase := gohbase.NewClient(zk, gohbase.RegionDialer(kerberosDialer(krb)),
		gohbase.EffectiveUser(principal))
	defer hbase.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := hrpc.NewGetStr(ctx, table, row)
	if err != nil {
		return err
	}
	result, err := hbase.Get(req)
	if err != nil {
		return err
	}
	fmt.Printf("Read %d cells\n", len(result.Cells))
	return nil
}

func kerberosDialer(krb *client.Client) func(context.Context, string, string) (net.Conn, error) {
	var dialer net.Dialer
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, err
		}
		ticket, key, err := krb.GetServiceTicket("hbase/" + strings.ToLower(host))
		if err != nil {
			return nil, fmt.Errorf("get HBase service ticket: %w", err)
		}

		conn, err := dialer.DialContext(ctx, network, addr)
		if err != nil {
			return nil, err
		}
		// shortcut: bound socket I/O with a deadline, use a cancellable GSSAPI client
		// when cancellation must interrupt Kerberos operations.
		deadline := time.Now().Add(10 * time.Second)
		if earlier, ok := ctx.Deadline(); ok && earlier.Before(deadline) {
			deadline = earlier
		}
		if err := conn.SetDeadline(deadline); err != nil {
			conn.Close()
			return nil, err
		}
		if err := authenticate(conn, krb, ticket, key); err != nil {
			conn.Close()
			return nil, fmt.Errorf("HBase SASL handshake: %w", err)
		}
		if err := conn.SetDeadline(time.Time{}); err != nil {
			conn.Close()
			return nil, err
		}
		return &authenticatedConn{Conn: conn}, nil
	}
}
