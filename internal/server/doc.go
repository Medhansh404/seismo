// Package server will implement the Phase 4 loopback-only embedded UI server
// for seismo (ADR-001, ADR-002).
//
// Planned capabilities:
//   - Loopback-only (127.0.0.1) HTTP server serving an embed.FS Canvas/WebGL UI
//   - Per-launch random session token authentication and strict Host/Origin
//     validation to prevent DNS rebinding
//   - Strict Content-Security-Policy (default-src 'self') and explicit opt-in
//     guards before binding non-loopback interfaces
package server
