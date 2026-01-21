// Package hotrestart implements hot restart functionality for zero-downtime
// upgrades. It enables a new process to take over listening sockets from an
// old process with coordinated draining and graceful shutdown.
package hotrestart
