// Copyright (C) 2026  The GoHBase Authors.  All rights reserved.
// This file is part of GoHBase.
// Use of this source code is governed by the Apache License 2.0
// that can be found in the COPYING file.

package hrpc

import (
	"testing"

	"github.com/google/go-cmp/cmp"
	"github.com/tsuna/gohbase/pb"
	"google.golang.org/protobuf/proto"
)

// TestCreateTableColumnFamilyConfigurationToProto checks that custom settings are encoded
// per family alongside family attributes, table attributes, and split keys.
func TestCreateTableColumnFamilyConfigurationToProto(t *testing.T) {
	families := map[string]map[string]string{
		"test_family1": {"MIN_VERSIONS": "1"},
		"test_family2": nil,
		"other":        nil,
	}
	configuration := map[string]map[string]string{
		"test_family1": {"custom.policy": "config1", "custom.empty": ""},
		"test_family2": {"custom.policy": "config2"},
	}
	splits := [][]byte{[]byte("first"), []byte("second")}
	ct := NewCreateTable(t.Context(), []byte("test_table"), families,
		ColumnFamilyConfiguration(configuration),
		TableAttributes(map[string]string{"NORMALIZATION_ENABLED": "true"}),
		SplitKeys(splits),
	)
	if err := ct.ValidateColumnFamilies(); err != nil {
		t.Fatal(err)
	}

	wire, err := proto.Marshal(ct.ToProto())
	if err != nil {
		t.Fatal(err)
	}
	var req pb.CreateTableRequest
	if err := proto.Unmarshal(wire, &req); err != nil {
		t.Fatal(err)
	}

	if diff := cmp.Diff(splits, req.GetSplitKeys()); diff != "" {
		t.Errorf("split keys (-want +got):\n%s", diff)
	}
	schema := req.GetTableSchema()
	tableAttrs := schema.GetAttributes()
	wantTableAttr := &pb.BytesBytesPair{
		First: []byte("NORMALIZATION_ENABLED"), Second: []byte("true"),
	}
	if len(tableAttrs) != 1 || !proto.Equal(tableAttrs[0], wantTableAttr) {
		t.Errorf("expected table attribute %v, got %v", wantTableAttr, tableAttrs)
	}

	gotConfig := make(map[string]map[string]string)
	gotMinVersions := make(map[string]string)
	for _, family := range schema.GetColumnFamilies() {
		name := string(family.GetName())
		pairs := family.GetConfiguration()
		if len(pairs) > 0 {
			settings := make(map[string]string, len(pairs))
			for _, pair := range pairs {
				settings[pair.GetName()] = pair.GetValue()
			}
			if len(settings) != len(pairs) {
				t.Errorf("family %q has duplicate configuration keys: %v", name, pairs)
			}
			gotConfig[name] = settings
		}
		for _, attr := range family.GetAttributes() {
			if string(attr.GetFirst()) == "MIN_VERSIONS" {
				gotMinVersions[name] = string(attr.GetSecond())
			}
		}
	}
	if diff := cmp.Diff(configuration, gotConfig); diff != "" {
		t.Errorf("family configuration (-want +got):\n%s", diff)
	}
	wantMinVersions := map[string]string{"test_family1": "1", "test_family2": "0", "other": "0"}
	if diff := cmp.Diff(wantMinVersions, gotMinVersions); diff != "" {
		t.Errorf("family MIN_VERSIONS (-want +got):\n%s", diff)
	}
}

// TestCreateTableOmitsEmptyColumnFamilyConfiguration checks that no configuration field
// is populated when the option is omitted or a family has no settings.
func TestCreateTableOmitsEmptyColumnFamilyConfiguration(t *testing.T) {
	const testFamily = "test_family1"
	families := map[string]map[string]string{testFamily: nil}
	cases := []struct {
		name    string
		options []func(*CreateTable)
	}{
		{name: "no option"},
		{name: "nil configuration", options: []func(*CreateTable){ColumnFamilyConfiguration(nil)}},
		{
			name: "empty configuration",
			options: []func(*CreateTable){
				ColumnFamilyConfiguration(map[string]map[string]string{}),
			},
		},
		{
			name: "nil family settings",
			options: []func(*CreateTable){
				ColumnFamilyConfiguration(map[string]map[string]string{testFamily: nil}),
			},
		},
		{
			name: "empty family settings",
			options: []func(*CreateTable){
				ColumnFamilyConfiguration(map[string]map[string]string{testFamily: {}}),
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ct := NewCreateTable(t.Context(), []byte("test_table"), families, tc.options...)
			if err := ct.ValidateColumnFamilies(); err != nil {
				t.Fatal(err)
			}
			req := ct.ToProto().(*pb.CreateTableRequest)
			gotFamilies := req.GetTableSchema().GetColumnFamilies()
			if len(gotFamilies) != 1 || string(gotFamilies[0].GetName()) != testFamily {
				t.Fatalf("expected family %q, got %v", testFamily, gotFamilies)
			}
			if got := gotFamilies[0].GetConfiguration(); got != nil {
				t.Errorf("expected no configuration field, got %v", got)
			}
		})
	}
}
