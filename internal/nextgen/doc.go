// Package nextgen provides initialization and management of next-generation
// Lattice components including edge computing, gRPC-Web, protocol detection,
// GitOps, and GraphQL gateway.
//
// Each component is initialized conditionally based on the NextGen section of
// the configuration file. Components expose health checks and statistics through
// admin API endpoints registered via RegisterAdminEndpoints.
package nextgen
