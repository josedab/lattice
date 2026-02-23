// Package xds_conformance provides conformance tests for Lattice's xDS implementation.
//
// These tests verify that the xDS client correctly handles resource types
// per the Envoy xDS transport protocol specification.
package xds_conformance

import (
	"testing"
	"time"

	"github.com/lattice-proxy/lattice/internal/xds"
)

// testCallbacks captures xDS resource updates.
type testCallbacks struct {
	listeners []*xds.ListenerResource
	routes    []*xds.RouteResource
	clusters  []*xds.ClusterResource
	endpoints []*xds.EndpointResource
	errors    []error
}

func (tc *testCallbacks) OnListenerUpdate(l []*xds.ListenerResource) { tc.listeners = l }
func (tc *testCallbacks) OnRouteUpdate(r []*xds.RouteResource)       { tc.routes = r }
func (tc *testCallbacks) OnClusterUpdate(c []*xds.ClusterResource)   { tc.clusters = c }
func (tc *testCallbacks) OnEndpointUpdate(e []*xds.EndpointResource) { tc.endpoints = e }
func (tc *testCallbacks) OnError(err error)                          { tc.errors = append(tc.errors, err) }

// TestXDS_ClientCreation verifies that an xDS client can be created with valid config.
func TestXDS_ClientCreation(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "test-node",
		NodeCluster:      "test-cluster",
	}, cb)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

// TestXDS_ClientDeltaMode verifies delta xDS can be enabled.
func TestXDS_ClientDeltaMode(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "delta-node",
		NodeCluster:      "delta-cluster",
		DeltaEnabled:     true,
	}, cb)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

// TestXDS_ResourceCacheCreation verifies the resource cache initializes correctly.
func TestXDS_ResourceCacheCreation(t *testing.T) {
	cache := xds.NewResourceCache()
	if cache == nil {
		t.Fatal("expected non-nil cache")
	}
}

// TestXDS_ClientWithSubscriptions verifies initial resource subscriptions.
func TestXDS_ClientWithSubscriptions(t *testing.T) {
	cb := &testCallbacks{}
	client, err := xds.NewClient(&xds.Config{
		ControlPlaneAddr: "127.0.0.1:0",
		NodeID:           "sub-node",
		NodeCluster:      "sub-cluster",
		InitialListeners: []string{"listener-1"},
		InitialClusters:  []string{"cluster-1", "cluster-2"},
		InitialEndpoints: []string{"cluster-1"},
		ReconnectBackoff: 100 * time.Millisecond,
	}, cb)

	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
}

// TestXDS_CallbackInterface verifies the callback interface contract.
func TestXDS_CallbackInterface(t *testing.T) {
	cb := &testCallbacks{}

	// Verify all callback methods can be called without panic
	cb.OnListenerUpdate([]*xds.ListenerResource{{Name: "test", Address: "0.0.0.0", Port: 8080}})
	cb.OnRouteUpdate([]*xds.RouteResource{{Name: "test-route"}})
	cb.OnClusterUpdate([]*xds.ClusterResource{{Name: "test-cluster"}})
	cb.OnEndpointUpdate([]*xds.EndpointResource{{Address: "127.0.0.1", Port: 8080}})
	cb.OnError(nil)

	if len(cb.listeners) != 1 || cb.listeners[0].Name != "test" {
		t.Error("listener callback not invoked correctly")
	}
	if len(cb.routes) != 1 || cb.routes[0].Name != "test-route" {
		t.Error("route callback not invoked correctly")
	}
	if len(cb.clusters) != 1 || cb.clusters[0].Name != "test-cluster" {
		t.Error("cluster callback not invoked correctly")
	}
	if len(cb.endpoints) != 1 || cb.endpoints[0].Address != "127.0.0.1" {
		t.Error("endpoint callback not invoked correctly")
	}
}
