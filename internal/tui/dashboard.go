package tui

import (
	"fmt"
	"strings"
	"time"

	"github.com/charmbracelet/bubbles/help"
	"github.com/charmbracelet/bubbles/key"
	"github.com/charmbracelet/bubbles/spinner"
	"github.com/charmbracelet/bubbles/viewport"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
)

// View represents different dashboard views.
type View int

const (
	ViewOverview View = iota
	ViewClusters
	ViewRoutes
	ViewMetrics
	ViewLogs
	ViewPlugins
	ViewLLM
)

// Dashboard is the main TUI model.
type Dashboard struct {
	currentView View
	width       int
	height      int
	spinner     spinner.Model
	viewport    viewport.Model
	help        help.Model
	keys        keyMap
	ready       bool
	lastUpdate  time.Time
	data        *DashboardData
	adminClient AdminClient
}

// DashboardData holds the data displayed in the dashboard.
type DashboardData struct {
	NodeID         string
	Uptime         time.Duration
	Version        string
	Clusters       []ClusterInfo
	Routes         []RouteInfo
	Metrics        MetricsSnapshot
	ActiveConns    int64
	TotalRequests  int64
	RequestsPerSec float64
	AvgLatencyMs   float64
	ErrorRate      float64
	LLMMetrics     *LLMMetricsData
	WasmPlugins    []PluginInfo
	Logs           []LogEntry
}

// ClusterInfo holds cluster display information.
type ClusterInfo struct {
	Name       string
	Endpoints  int
	Healthy    int
	LBType     string
	ActiveReqs int64
}

// RouteInfo holds route display information.
type RouteInfo struct {
	Name     string
	Match    string
	Cluster  string
	Requests int64
}

// MetricsSnapshot holds metrics for display.
type MetricsSnapshot struct {
	CPUUsage   float64
	MemoryMB   float64
	Goroutines int
	OpenConns  int
}

// LLMMetricsData holds LLM gateway metrics.
type LLMMetricsData struct {
	TotalRequests int64
	CacheHitRate  float64
	AvgLatencyMs  float64
	TotalCost     float64
}

// PluginInfo holds plugin display information.
type PluginInfo struct {
	Name    string
	Type    string
	Loaded  time.Time
	Enabled bool
}

// LogEntry represents a log line.
type LogEntry struct {
	Time    time.Time
	Level   string
	Message string
}

// AdminClient is the interface for fetching data.
type AdminClient interface {
	GetDashboardData() (*DashboardData, error)
}

// keyMap defines keybindings.
type keyMap struct {
	Up      key.Binding
	Down    key.Binding
	Left    key.Binding
	Right   key.Binding
	Tab     key.Binding
	Refresh key.Binding
	Quit    key.Binding
	Help    key.Binding
}

func defaultKeyMap() keyMap {
	return keyMap{
		Up: key.NewBinding(
			key.WithKeys("up", "k"),
			key.WithHelp("↑/k", "up"),
		),
		Down: key.NewBinding(
			key.WithKeys("down", "j"),
			key.WithHelp("↓/j", "down"),
		),
		Left: key.NewBinding(
			key.WithKeys("left", "h"),
			key.WithHelp("←/h", "prev tab"),
		),
		Right: key.NewBinding(
			key.WithKeys("right", "l"),
			key.WithHelp("→/l", "next tab"),
		),
		Tab: key.NewBinding(
			key.WithKeys("tab"),
			key.WithHelp("tab", "switch view"),
		),
		Refresh: key.NewBinding(
			key.WithKeys("r"),
			key.WithHelp("r", "refresh"),
		),
		Quit: key.NewBinding(
			key.WithKeys("q", "ctrl+c"),
			key.WithHelp("q", "quit"),
		),
		Help: key.NewBinding(
			key.WithKeys("?"),
			key.WithHelp("?", "help"),
		),
	}
}

// ShortHelp returns keybindings for the short help view.
func (k keyMap) ShortHelp() []key.Binding {
	return []key.Binding{k.Tab, k.Refresh, k.Quit, k.Help}
}

// FullHelp returns keybindings for the full help view.
func (k keyMap) FullHelp() [][]key.Binding {
	return [][]key.Binding{
		{k.Up, k.Down, k.Left, k.Right},
		{k.Tab, k.Refresh, k.Quit, k.Help},
	}
}

// Styles
var (
	titleStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#FAFAFA")).
			Background(lipgloss.Color("#7D56F4")).
			Padding(0, 1)

	tabStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#888888")).
			Padding(0, 1)

	activeTabStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#FAFAFA")).
			Background(lipgloss.Color("#7D56F4")).
			Padding(0, 1)

	boxStyle = lipgloss.NewStyle().
			Border(lipgloss.RoundedBorder()).
			BorderForeground(lipgloss.Color("#7D56F4")).
			Padding(0, 1)

	healthyStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#04B575"))

	unhealthyStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FF4672"))

	warningStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#FFB347"))

	dimStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#666666"))

	statLabelStyle = lipgloss.NewStyle().
			Foreground(lipgloss.Color("#888888"))

	statValueStyle = lipgloss.NewStyle().
			Bold(true).
			Foreground(lipgloss.Color("#FAFAFA"))
)

// NewDashboard creates a new dashboard.
func NewDashboard(client AdminClient) *Dashboard {
	s := spinner.New()
	s.Spinner = spinner.Dot
	s.Style = lipgloss.NewStyle().Foreground(lipgloss.Color("#7D56F4"))

	return &Dashboard{
		currentView: ViewOverview,
		spinner:     s,
		help:        help.New(),
		keys:        defaultKeyMap(),
		adminClient: client,
		data:        &DashboardData{},
	}
}

// Init initializes the dashboard.
func (d *Dashboard) Init() tea.Cmd {
	return tea.Batch(
		d.spinner.Tick,
		d.fetchData,
		tickCmd(),
	)
}

// tickMsg is sent periodically to refresh data.
type tickMsg time.Time

// dataMsg contains fetched dashboard data.
type dataMsg struct {
	data *DashboardData
	err  error
}

func tickCmd() tea.Cmd {
	return tea.Tick(time.Second, func(t time.Time) tea.Msg {
		return tickMsg(t)
	})
}

func (d *Dashboard) fetchData() tea.Msg {
	if d.adminClient == nil {
		data := d.generateMockData()
		data.NodeID = data.NodeID + " [DEMO]"
		return dataMsg{data: data, err: nil}
	}
	data, err := d.adminClient.GetDashboardData()
	return dataMsg{data: data, err: err}
}

// generateMockData generates sample data for demo.
func (d *Dashboard) generateMockData() *DashboardData {
	return &DashboardData{
		NodeID:         "lattice-node-1",
		Uptime:         time.Since(time.Now().Add(-2 * time.Hour)),
		Version:        "v0.1.0",
		ActiveConns:    1247,
		TotalRequests:  5823491,
		RequestsPerSec: 2341.5,
		AvgLatencyMs:   0.42,
		ErrorRate:      0.0012,
		Clusters: []ClusterInfo{
			{Name: "api-backend", Endpoints: 5, Healthy: 5, LBType: "round_robin", ActiveReqs: 234},
			{Name: "auth-service", Endpoints: 3, Healthy: 3, LBType: "least_request", ActiveReqs: 45},
			{Name: "cache-cluster", Endpoints: 4, Healthy: 3, LBType: "random", ActiveReqs: 89},
			{Name: "ml-inference", Endpoints: 2, Healthy: 2, LBType: "round_robin", ActiveReqs: 12},
		},
		Routes: []RouteInfo{
			{Name: "api-v1", Match: "/api/v1/*", Cluster: "api-backend", Requests: 2341234},
			{Name: "api-v2", Match: "/api/v2/*", Cluster: "api-backend", Requests: 1234567},
			{Name: "auth", Match: "/auth/*", Cluster: "auth-service", Requests: 456789},
			{Name: "static", Match: "/static/*", Cluster: "cache-cluster", Requests: 789012},
		},
		Metrics: MetricsSnapshot{
			CPUUsage:   23.5,
			MemoryMB:   128.4,
			Goroutines: 847,
			OpenConns:  1247,
		},
		LLMMetrics: &LLMMetricsData{
			TotalRequests: 12456,
			CacheHitRate:  0.67,
			AvgLatencyMs:  234.5,
			TotalCost:     45.23,
		},
		WasmPlugins: []PluginInfo{
			{Name: "auth-plugin", Type: "wasm", Loaded: time.Now().Add(-1 * time.Hour), Enabled: true},
			{Name: "rate-limit", Type: "wasm", Loaded: time.Now().Add(-2 * time.Hour), Enabled: true},
		},
	}
}

// Update handles messages.
func (d *Dashboard) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	var cmds []tea.Cmd

	switch msg := msg.(type) {
	case tea.KeyMsg:
		switch {
		case key.Matches(msg, d.keys.Quit):
			return d, tea.Quit
		case key.Matches(msg, d.keys.Tab), key.Matches(msg, d.keys.Right):
			d.currentView = (d.currentView + 1) % 7
		case key.Matches(msg, d.keys.Left):
			d.currentView = (d.currentView + 6) % 7
		case key.Matches(msg, d.keys.Refresh):
			cmds = append(cmds, d.fetchData)
		}

	case tea.WindowSizeMsg:
		d.width = msg.Width
		d.height = msg.Height
		if !d.ready {
			d.viewport = viewport.New(msg.Width, msg.Height-6)
			d.ready = true
		} else {
			d.viewport.Width = msg.Width
			d.viewport.Height = msg.Height - 6
		}

	case tickMsg:
		d.lastUpdate = time.Time(msg)
		cmds = append(cmds, tickCmd())
		cmds = append(cmds, d.fetchData)

	case dataMsg:
		if msg.err == nil && msg.data != nil {
			d.data = msg.data
		}

	case spinner.TickMsg:
		var cmd tea.Cmd
		d.spinner, cmd = d.spinner.Update(msg)
		cmds = append(cmds, cmd)
	}

	var cmd tea.Cmd
	d.viewport, cmd = d.viewport.Update(msg)
	cmds = append(cmds, cmd)

	return d, tea.Batch(cmds...)
}

// View renders the dashboard.
func (d *Dashboard) View() string {
	if !d.ready {
		return fmt.Sprintf("\n  %s Loading...", d.spinner.View())
	}

	var b strings.Builder

	// Header
	b.WriteString(d.renderHeader())
	b.WriteString("\n")

	// Tabs
	b.WriteString(d.renderTabs())
	b.WriteString("\n\n")

	// Content based on current view
	content := d.renderCurrentView()
	d.viewport.SetContent(content)
	b.WriteString(d.viewport.View())

	// Footer
	b.WriteString("\n")
	b.WriteString(d.help.View(d.keys))

	return b.String()
}

func (d *Dashboard) renderHeader() string {
	title := titleStyle.Render(" LATTICE ")
	version := dimStyle.Render(fmt.Sprintf("v%s", d.data.Version))
	uptime := dimStyle.Render(fmt.Sprintf("Uptime: %s", formatDuration(d.data.Uptime)))

	leftPart := lipgloss.JoinHorizontal(lipgloss.Center, title, "  ", version)
	rightPart := uptime

	padding := d.width - lipgloss.Width(leftPart) - lipgloss.Width(rightPart) - 2
	if padding < 0 {
		padding = 0
	}

	return leftPart + strings.Repeat(" ", padding) + rightPart
}

func (d *Dashboard) renderTabs() string {
	tabs := []string{"Overview", "Clusters", "Routes", "Metrics", "Logs", "Plugins", "LLM"}
	var rendered []string

	for i, tab := range tabs {
		if View(i) == d.currentView {
			rendered = append(rendered, activeTabStyle.Render(tab))
		} else {
			rendered = append(rendered, tabStyle.Render(tab))
		}
	}

	return lipgloss.JoinHorizontal(lipgloss.Top, rendered...)
}

func (d *Dashboard) renderCurrentView() string {
	switch d.currentView {
	case ViewOverview:
		return d.renderOverview()
	case ViewClusters:
		return d.renderClusters()
	case ViewRoutes:
		return d.renderRoutes()
	case ViewMetrics:
		return d.renderMetrics()
	case ViewLogs:
		return d.renderLogs()
	case ViewPlugins:
		return d.renderPlugins()
	case ViewLLM:
		return d.renderLLM()
	default:
		return ""
	}
}

func (d *Dashboard) renderOverview() string {
	var b strings.Builder

	// Stats row
	stats := []struct {
		label string
		value string
	}{
		{"Active Connections", fmt.Sprintf("%d", d.data.ActiveConns)},
		{"Total Requests", formatNumber(d.data.TotalRequests)},
		{"Requests/sec", fmt.Sprintf("%.1f", d.data.RequestsPerSec)},
		{"Avg Latency", fmt.Sprintf("%.2fms", d.data.AvgLatencyMs)},
		{"Error Rate", fmt.Sprintf("%.2f%%", d.data.ErrorRate*100)},
	}

	var statBoxes []string
	for _, s := range stats {
		box := boxStyle.Render(
			statLabelStyle.Render(s.label) + "\n" +
				statValueStyle.Render(s.value),
		)
		statBoxes = append(statBoxes, box)
	}
	b.WriteString(lipgloss.JoinHorizontal(lipgloss.Top, statBoxes...))
	b.WriteString("\n\n")

	// Clusters summary
	b.WriteString(titleStyle.Render(" Clusters "))
	b.WriteString("\n\n")

	for _, c := range d.data.Clusters {
		healthStatus := healthyStyle.Render("●")
		if c.Healthy < c.Endpoints {
			healthStatus = warningStyle.Render("●")
		}
		if c.Healthy == 0 {
			healthStatus = unhealthyStyle.Render("●")
		}

		line := fmt.Sprintf("  %s %-20s %d/%d endpoints  %-15s  %d active",
			healthStatus, c.Name, c.Healthy, c.Endpoints, c.LBType, c.ActiveReqs)
		b.WriteString(line)
		b.WriteString("\n")
	}

	return b.String()
}

func (d *Dashboard) renderClusters() string {
	var b strings.Builder

	header := fmt.Sprintf("  %-25s %-15s %-12s %-15s %s",
		"CLUSTER", "ENDPOINTS", "HEALTHY", "LOAD BALANCER", "ACTIVE REQS")
	b.WriteString(dimStyle.Render(header))
	b.WriteString("\n")
	b.WriteString(dimStyle.Render(strings.Repeat("─", 80)))
	b.WriteString("\n")

	for _, c := range d.data.Clusters {
		healthColor := healthyStyle
		if c.Healthy < c.Endpoints {
			healthColor = warningStyle
		}
		if c.Healthy == 0 {
			healthColor = unhealthyStyle
		}

		line := fmt.Sprintf("  %-25s %-15d %s  %-15s %d",
			c.Name,
			c.Endpoints,
			healthColor.Render(fmt.Sprintf("%-12d", c.Healthy)),
			c.LBType,
			c.ActiveReqs,
		)
		b.WriteString(line)
		b.WriteString("\n")
	}

	return b.String()
}

func (d *Dashboard) renderRoutes() string {
	var b strings.Builder

	header := fmt.Sprintf("  %-20s %-25s %-20s %s",
		"ROUTE", "MATCH", "CLUSTER", "REQUESTS")
	b.WriteString(dimStyle.Render(header))
	b.WriteString("\n")
	b.WriteString(dimStyle.Render(strings.Repeat("─", 80)))
	b.WriteString("\n")

	for _, r := range d.data.Routes {
		line := fmt.Sprintf("  %-20s %-25s %-20s %s",
			r.Name, r.Match, r.Cluster, formatNumber(r.Requests))
		b.WriteString(line)
		b.WriteString("\n")
	}

	return b.String()
}

func (d *Dashboard) renderMetrics() string {
	var b strings.Builder

	b.WriteString(titleStyle.Render(" System Metrics "))
	b.WriteString("\n\n")

	metrics := []struct {
		label string
		value string
		bar   float64
	}{
		{"CPU Usage", fmt.Sprintf("%.1f%%", d.data.Metrics.CPUUsage), d.data.Metrics.CPUUsage / 100},
		{"Memory", fmt.Sprintf("%.1f MB", d.data.Metrics.MemoryMB), d.data.Metrics.MemoryMB / 1024},
		{"Goroutines", fmt.Sprintf("%d", d.data.Metrics.Goroutines), float64(d.data.Metrics.Goroutines) / 2000},
		{"Connections", fmt.Sprintf("%d", d.data.Metrics.OpenConns), float64(d.data.Metrics.OpenConns) / 5000},
	}

	for _, m := range metrics {
		b.WriteString(fmt.Sprintf("  %-15s ", m.label))
		b.WriteString(renderProgressBar(m.bar, 30))
		b.WriteString(fmt.Sprintf(" %s\n", m.value))
	}

	return b.String()
}

func (d *Dashboard) renderLogs() string {
	var b strings.Builder

	b.WriteString(titleStyle.Render(" Recent Logs "))
	b.WriteString("\n\n")

	if len(d.data.Logs) == 0 {
		b.WriteString(dimStyle.Render("  No log entries available"))
		return b.String()
	}

	for _, entry := range d.data.Logs {
		var levelStyle lipgloss.Style
		switch entry.Level {
		case "ERROR":
			levelStyle = unhealthyStyle
		case "WARN":
			levelStyle = warningStyle
		case "INFO":
			levelStyle = healthyStyle
		default:
			levelStyle = dimStyle
		}

		ts := entry.Time.Format("15:04:05.000")
		line := fmt.Sprintf("  %s %s %s",
			dimStyle.Render(ts),
			levelStyle.Render(fmt.Sprintf("%-5s", entry.Level)),
			entry.Message,
		)
		b.WriteString(line)
		b.WriteString("\n")
	}

	return b.String()
}

func (d *Dashboard) renderPlugins() string {
	var b strings.Builder

	b.WriteString(titleStyle.Render(" Wasm Plugins "))
	b.WriteString("\n\n")

	if len(d.data.WasmPlugins) == 0 {
		b.WriteString(dimStyle.Render("  No plugins loaded"))
		return b.String()
	}

	header := fmt.Sprintf("  %-25s %-10s %-20s %s",
		"NAME", "TYPE", "LOADED", "STATUS")
	b.WriteString(dimStyle.Render(header))
	b.WriteString("\n")
	b.WriteString(dimStyle.Render(strings.Repeat("─", 70)))
	b.WriteString("\n")

	for _, p := range d.data.WasmPlugins {
		status := healthyStyle.Render("enabled")
		if !p.Enabled {
			status = dimStyle.Render("disabled")
		}

		line := fmt.Sprintf("  %-25s %-10s %-20s %s",
			p.Name, p.Type, formatDuration(time.Since(p.Loaded))+" ago", status)
		b.WriteString(line)
		b.WriteString("\n")
	}

	return b.String()
}

func (d *Dashboard) renderLLM() string {
	var b strings.Builder

	b.WriteString(titleStyle.Render(" LLM Gateway "))
	b.WriteString("\n\n")

	if d.data.LLMMetrics == nil {
		b.WriteString(dimStyle.Render("  LLM Gateway not enabled"))
		return b.String()
	}

	llm := d.data.LLMMetrics

	stats := []struct {
		label string
		value string
	}{
		{"Total Requests", formatNumber(llm.TotalRequests)},
		{"Cache Hit Rate", fmt.Sprintf("%.1f%%", llm.CacheHitRate*100)},
		{"Avg Latency", fmt.Sprintf("%.1fms", llm.AvgLatencyMs)},
		{"Total Cost", fmt.Sprintf("$%.2f", llm.TotalCost)},
	}

	var statBoxes []string
	for _, s := range stats {
		box := boxStyle.Render(
			statLabelStyle.Render(s.label) + "\n" +
				statValueStyle.Render(s.value),
		)
		statBoxes = append(statBoxes, box)
	}
	b.WriteString(lipgloss.JoinHorizontal(lipgloss.Top, statBoxes...))

	b.WriteString("\n\n")
	b.WriteString("  Cache Hit Rate: ")
	b.WriteString(renderProgressBar(llm.CacheHitRate, 40))
	b.WriteString(fmt.Sprintf(" %.1f%%", llm.CacheHitRate*100))

	return b.String()
}

// Helper functions
func formatDuration(d time.Duration) string {
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	}
	return fmt.Sprintf("%dd%dh", int(d.Hours())/24, int(d.Hours())%24)
}

func formatNumber(n int64) string {
	if n >= 1_000_000_000 {
		return fmt.Sprintf("%.1fB", float64(n)/1_000_000_000)
	}
	if n >= 1_000_000 {
		return fmt.Sprintf("%.1fM", float64(n)/1_000_000)
	}
	if n >= 1_000 {
		return fmt.Sprintf("%.1fK", float64(n)/1_000)
	}
	return fmt.Sprintf("%d", n)
}

func renderProgressBar(progress float64, width int) string {
	if progress < 0 {
		progress = 0
	}
	if progress > 1 {
		progress = 1
	}

	filled := int(progress * float64(width))
	empty := width - filled

	bar := strings.Repeat("█", filled) + strings.Repeat("░", empty)

	color := lipgloss.Color("#04B575")
	if progress > 0.7 {
		color = lipgloss.Color("#FFB347")
	}
	if progress > 0.9 {
		color = lipgloss.Color("#FF4672")
	}

	return lipgloss.NewStyle().Foreground(color).Render(bar)
}

// Run starts the TUI dashboard.
func Run(client AdminClient) error {
	p := tea.NewProgram(
		NewDashboard(client),
		tea.WithAltScreen(),
		tea.WithMouseCellMotion(),
	)

	_, err := p.Run()
	return err
}
