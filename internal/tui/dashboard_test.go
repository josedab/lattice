package tui

import (
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/key"
	tea "github.com/charmbracelet/bubbletea"
)

// MockAdminClient implements AdminClient for testing.
type MockAdminClient struct {
	data      *DashboardData
	err       error
	callCount int
}

func (m *MockAdminClient) GetDashboardData() (*DashboardData, error) {
	m.callCount++
	return m.data, m.err
}

// TestNewDashboard tests dashboard creation.
func TestNewDashboard(t *testing.T) {
	client := &MockAdminClient{}
	d := NewDashboard(client)

	if d == nil {
		t.Fatal("expected dashboard to be created")
	}

	if d.currentView != ViewOverview {
		t.Error("expected initial view to be Overview")
	}

	if d.adminClient != client {
		t.Error("expected admin client to be set")
	}

	if d.data == nil {
		t.Error("expected data to be initialized")
	}
}

// TestNewDashboard_NilClient tests dashboard creation with nil client.
func TestNewDashboard_NilClient(t *testing.T) {
	d := NewDashboard(nil)

	if d == nil {
		t.Fatal("expected dashboard to be created even with nil client")
	}

	if d.adminClient != nil {
		t.Error("expected nil admin client")
	}
}

// TestDashboard_Init tests dashboard initialization.
func TestDashboard_Init(t *testing.T) {
	d := NewDashboard(nil)
	cmd := d.Init()

	if cmd == nil {
		t.Error("expected init to return a command")
	}
}

// TestDashboard_Update_Quit tests quit key handling.
func TestDashboard_Update_Quit(t *testing.T) {
	d := NewDashboard(nil)

	// Test 'q' key
	msg := tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'q'}}
	model, cmd := d.Update(msg)

	if model == nil {
		t.Fatal("expected model to be returned")
	}

	// Check that quit command was returned
	if cmd == nil {
		t.Error("expected quit command to be returned")
	}
}

// TestDashboard_Update_TabSwitch tests tab switching.
func TestDashboard_Update_TabSwitch(t *testing.T) {
	d := NewDashboard(nil)
	d.ready = true

	// Verify initial view
	if d.currentView != ViewOverview {
		t.Error("expected initial view to be Overview")
	}

	// Press tab to switch view
	tabMsg := tea.KeyMsg{Type: tea.KeyTab}
	model, _ := d.Update(tabMsg)
	updated := model.(*Dashboard)

	if updated.currentView != ViewClusters {
		t.Errorf("expected view to be Clusters after tab, got %d", updated.currentView)
	}

	// Press tab again
	model, _ = updated.Update(tabMsg)
	updated = model.(*Dashboard)

	if updated.currentView != ViewRoutes {
		t.Errorf("expected view to be Routes after second tab, got %d", updated.currentView)
	}
}

// TestDashboard_Update_LeftRight tests left/right navigation.
func TestDashboard_Update_LeftRight(t *testing.T) {
	d := NewDashboard(nil)
	d.ready = true
	d.currentView = ViewClusters // Start at clusters

	// Press left to go back
	leftMsg := tea.KeyMsg{Type: tea.KeyLeft}
	model, _ := d.Update(leftMsg)
	updated := model.(*Dashboard)

	if updated.currentView != ViewOverview {
		t.Errorf("expected view to be Overview after left, got %d", updated.currentView)
	}

	// Press right to go forward
	rightMsg := tea.KeyMsg{Type: tea.KeyRight}
	model, _ = updated.Update(rightMsg)
	updated = model.(*Dashboard)

	if updated.currentView != ViewClusters {
		t.Errorf("expected view to be Clusters after right, got %d", updated.currentView)
	}
}

// TestDashboard_Update_WindowSize tests window size handling.
func TestDashboard_Update_WindowSize(t *testing.T) {
	d := NewDashboard(nil)

	msg := tea.WindowSizeMsg{Width: 100, Height: 40}
	model, _ := d.Update(msg)
	updated := model.(*Dashboard)

	if updated.width != 100 {
		t.Errorf("expected width 100, got %d", updated.width)
	}

	if updated.height != 40 {
		t.Errorf("expected height 40, got %d", updated.height)
	}

	if !updated.ready {
		t.Error("expected dashboard to be ready after window size message")
	}
}

// TestDashboard_Update_DataMsg tests data message handling.
func TestDashboard_Update_DataMsg(t *testing.T) {
	d := NewDashboard(nil)

	testData := &DashboardData{
		NodeID:        "test-node",
		ActiveConns:   100,
		TotalRequests: 1000,
	}

	msg := dataMsg{data: testData, err: nil}
	model, _ := d.Update(msg)
	updated := model.(*Dashboard)

	if updated.data.NodeID != "test-node" {
		t.Errorf("expected NodeID 'test-node', got %s", updated.data.NodeID)
	}

	if updated.data.ActiveConns != 100 {
		t.Errorf("expected ActiveConns 100, got %d", updated.data.ActiveConns)
	}
}

// TestDashboard_Update_TickMsg tests tick message handling.
func TestDashboard_Update_TickMsg(t *testing.T) {
	d := NewDashboard(nil)

	tickTime := time.Now()
	msg := tickMsg(tickTime)
	model, cmd := d.Update(msg)
	updated := model.(*Dashboard)

	if updated.lastUpdate.IsZero() {
		t.Error("expected lastUpdate to be set after tick")
	}

	if cmd == nil {
		t.Error("expected command to be returned for next tick")
	}
}

// TestDashboard_View_Loading tests loading state view.
func TestDashboard_View_Loading(t *testing.T) {
	d := NewDashboard(nil)
	d.ready = false

	view := d.View()

	if view == "" {
		t.Error("expected view to return loading state")
	}

	if !containsSubstring(view, "Loading") {
		t.Error("expected view to contain 'Loading'")
	}
}

// TestDashboard_View_Ready tests ready state view.
func TestDashboard_View_Ready(t *testing.T) {
	d := NewDashboard(nil)
	d.ready = true
	d.width = 100
	d.height = 40
	d.data = &DashboardData{
		Version: "0.1.0",
		Clusters: []ClusterInfo{
			{Name: "test-cluster", Endpoints: 3, Healthy: 3, LBType: "round_robin"},
		},
	}

	// Initialize viewport
	msg := tea.WindowSizeMsg{Width: 100, Height: 40}
	d.Update(msg)

	view := d.View()

	if view == "" {
		t.Error("expected view to return content")
	}
}

// TestDashboard_GenerateMockData tests mock data generation.
func TestDashboard_GenerateMockData(t *testing.T) {
	d := NewDashboard(nil)
	data := d.generateMockData()

	if data == nil {
		t.Fatal("expected mock data to be generated")
	}

	if data.NodeID == "" {
		t.Error("expected NodeID to be set")
	}

	if len(data.Clusters) == 0 {
		t.Error("expected clusters to be populated")
	}

	if len(data.Routes) == 0 {
		t.Error("expected routes to be populated")
	}

	if data.LLMMetrics == nil {
		t.Error("expected LLM metrics to be populated")
	}

	if len(data.WasmPlugins) == 0 {
		t.Error("expected WASM plugins to be populated")
	}
}

// TestKeyMap tests key bindings.
func TestKeyMap(t *testing.T) {
	km := defaultKeyMap()

	tests := []struct {
		name    string
		binding key.Binding
		keys    []string
	}{
		{"Up", km.Up, []string{"up", "k"}},
		{"Down", km.Down, []string{"down", "j"}},
		{"Left", km.Left, []string{"left", "h"}},
		{"Right", km.Right, []string{"right", "l"}},
		{"Tab", km.Tab, []string{"tab"}},
		{"Refresh", km.Refresh, []string{"r"}},
		{"Quit", km.Quit, []string{"q", "ctrl+c"}},
		{"Help", km.Help, []string{"?"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keys := tt.binding.Keys()
			if len(keys) != len(tt.keys) {
				t.Errorf("expected %d keys, got %d", len(tt.keys), len(keys))
			}
			for i, k := range tt.keys {
				if i < len(keys) && keys[i] != k {
					t.Errorf("expected key %s, got %s", k, keys[i])
				}
			}
		})
	}
}

// TestKeyMap_ShortHelp tests short help.
func TestKeyMap_ShortHelp(t *testing.T) {
	km := defaultKeyMap()
	help := km.ShortHelp()

	if len(help) != 4 {
		t.Errorf("expected 4 short help bindings, got %d", len(help))
	}
}

// TestKeyMap_FullHelp tests full help.
func TestKeyMap_FullHelp(t *testing.T) {
	km := defaultKeyMap()
	help := km.FullHelp()

	if len(help) != 2 {
		t.Errorf("expected 2 help rows, got %d", len(help))
	}

	if len(help[0]) != 4 {
		t.Errorf("expected 4 bindings in first row, got %d", len(help[0]))
	}

	if len(help[1]) != 4 {
		t.Errorf("expected 4 bindings in second row, got %d", len(help[1]))
	}
}

// TestView_Constants tests view constants.
func TestView_Constants(t *testing.T) {
	views := []View{
		ViewOverview,
		ViewClusters,
		ViewRoutes,
		ViewMetrics,
		ViewLogs,
		ViewPlugins,
		ViewLLM,
	}

	for i, v := range views {
		if int(v) != i {
			t.Errorf("expected View %d to have value %d, got %d", i, i, v)
		}
	}
}

// TestDashboard_RenderCurrentView tests all view renders.
func TestDashboard_RenderCurrentView(t *testing.T) {
	d := NewDashboard(nil)
	d.ready = true
	d.width = 100
	d.height = 40
	d.data = d.generateMockData()

	views := []View{
		ViewOverview,
		ViewClusters,
		ViewRoutes,
		ViewMetrics,
		ViewLogs,
		ViewPlugins,
		ViewLLM,
	}

	for _, v := range views {
		t.Run(viewName(v), func(t *testing.T) {
			d.currentView = v
			content := d.renderCurrentView()
			// Each view should return some content
			if v != ViewLogs && content == "" {
				t.Errorf("expected non-empty content for view %d", v)
			}
		})
	}
}

// TestDashboard_FetchData_WithClient tests data fetching with client.
func TestDashboard_FetchData_WithClient(t *testing.T) {
	testData := &DashboardData{
		NodeID:        "client-node",
		ActiveConns:   200,
		TotalRequests: 2000,
	}

	client := &MockAdminClient{data: testData}
	d := NewDashboard(client)

	msg := d.fetchData()
	dataMsg, ok := msg.(dataMsg)

	if !ok {
		t.Fatal("expected dataMsg type")
	}

	if dataMsg.data.NodeID != "client-node" {
		t.Errorf("expected NodeID 'client-node', got %s", dataMsg.data.NodeID)
	}

	if client.callCount != 1 {
		t.Errorf("expected 1 call to GetDashboardData, got %d", client.callCount)
	}
}

// TestDashboard_FetchData_WithoutClient tests data fetching without client.
func TestDashboard_FetchData_WithoutClient(t *testing.T) {
	d := NewDashboard(nil)

	msg := d.fetchData()
	dataMsg, ok := msg.(dataMsg)

	if !ok {
		t.Fatal("expected dataMsg type")
	}

	if dataMsg.data == nil {
		t.Error("expected mock data when client is nil")
	}

	if dataMsg.data.NodeID == "" {
		t.Error("expected mock data to have NodeID")
	}
}

// TestDashboard_ViewWrapping tests view wrapping at boundaries.
func TestDashboard_ViewWrapping(t *testing.T) {
	d := NewDashboard(nil)
	d.ready = true

	// Start at LLM (last view)
	d.currentView = ViewLLM

	// Press right/tab - should wrap to Overview
	rightMsg := tea.KeyMsg{Type: tea.KeyRight}
	model, _ := d.Update(rightMsg)
	updated := model.(*Dashboard)

	if updated.currentView != ViewOverview {
		t.Errorf("expected view to wrap to Overview, got %d", updated.currentView)
	}

	// Press left - should wrap to LLM
	leftMsg := tea.KeyMsg{Type: tea.KeyLeft}
	model, _ = updated.Update(leftMsg)
	updated = model.(*Dashboard)

	if updated.currentView != ViewLLM {
		t.Errorf("expected view to wrap to LLM, got %d", updated.currentView)
	}
}

// Helper functions

func viewName(v View) string {
	names := []string{"Overview", "Clusters", "Routes", "Metrics", "Logs", "Plugins", "LLM"}
	if int(v) < len(names) {
		return names[v]
	}
	return "Unknown"
}

func containsSubstring(s, substr string) bool {
	for i := 0; i <= len(s)-len(substr); i++ {
		if s[i:i+len(substr)] == substr {
			return true
		}
	}
	return false
}
