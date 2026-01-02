// Package proxy implements the HTTP proxy server for Lattice.
//
// The proxy server handles incoming HTTP requests, routes them through
// the filter chain, matches routes, and forwards requests to upstream
// clusters.
//
// # Request Flow
//
// Requests are processed through the following pipeline:
//
//  1. Accept connection and parse HTTP request
//  2. Extract trace context from headers
//  3. Execute request filters (auth, rate limit, etc.)
//  4. Match request to a route
//  5. Select backend cluster and endpoint
//  6. Forward request to upstream
//  7. Execute response filters (compression, etc.)
//  8. Return response to client
//
// # Server Configuration
//
//	config := proxy.ServerConfig{
//	    Address:         ":8080",
//	    ReadTimeout:     30 * time.Second,
//	    WriteTimeout:    30 * time.Second,
//	    IdleTimeout:     120 * time.Second,
//	    MaxHeaderBytes:  1 << 20, // 1MB
//	    ShutdownTimeout: 30 * time.Second,
//	}
//
//	server := proxy.NewServer(config, clusterManager, routeTable, filterChain)
//
// # HTTP Handler
//
// The Server implements http.Handler for integration with standard
// HTTP infrastructure:
//
//	server := proxy.NewServer(...)
//	http.ListenAndServe(":8080", server)
//
// # Graceful Shutdown
//
// The server supports graceful shutdown with connection draining:
//
//	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
//	defer cancel()
//	server.Shutdown(ctx)
//
// Active connections are tracked and allowed to complete before shutdown.
//
// # TLS/HTTPS
//
// TLS can be configured per-listener with support for mTLS:
//
//	tlsConfig := &tls.Config{
//	    Certificates: []tls.Certificate{cert},
//	    ClientAuth:   tls.RequireAndVerifyClientCert,
//	    ClientCAs:    caPool,
//	}
//
//	server.ListenAndServeTLS(tlsConfig)
//
// # Observability
//
// The proxy integrates with the observability package for metrics,
// tracing, and logging. Request spans are created for each request
// and propagated to upstream services.
package proxy
