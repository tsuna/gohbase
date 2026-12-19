// Copyright (C) 2026  The GoHBase Authors.  All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package gohbase

import (
	"strings"
	"testing"

	"github.com/tsuna/gohbase/hrpc"
	mockRegion "github.com/tsuna/gohbase/test/mock/region"
	"go.uber.org/mock/gomock"
)

// TestCreateTableRejectsUndeclaredColumnFamily checks that invalid configuration names
// the undeclared family in the error before the client queues any RPC.
func TestCreateTableRejectsUndeclaredColumnFamily(t *testing.T) {
	ctrl := gomock.NewController(t)
	master := mockRegion.NewMockRegionClient(ctrl)
	master.EXPECT().QueueRPC(gomock.Any()).Times(0)
	ac := newAdminClient("unused").(*client)
	ac.adminRegionInfo.SetClient(master)

	const testFamily = "test_family1"
	families := map[string]map[string]string{testFamily: nil}
	configuration := map[string]map[string]string{
		testFamily: {"custom.policy": "valid"},
		"missing":  {"custom.policy": "invalid"},
	}
	req := hrpc.NewCreateTable(t.Context(), []byte("test_table"), families,
		hrpc.ColumnFamilyConfiguration(configuration))
	err := ac.CreateTable(req)
	if err == nil || !strings.Contains(err.Error(), `undeclared family "missing"`) {
		t.Fatalf("expected an error naming the undeclared family %q, got %v", "missing", err)
	}
}
