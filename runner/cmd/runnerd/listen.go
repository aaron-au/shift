package main

import (
	"errors"
	"fmt"
	"net"
	"strings"
)

// loopbackListen reports whether a control-API listen address is reachable
// only from this host.
//
// This is a security classification, not a formatting nicety, so it fails
// CLOSED: anything it cannot positively identify as loopback is treated as
// reachable from somewhere else. The cases that matter and used to be got
// wrong by a `strings.HasPrefix(addr, "127.0.0.1:")` test:
//
//   - "", ":8340", "0.0.0.0:8340", "[::]:8340" — WILDCARD binds. They listen
//     on every interface the host has, which is the exposure the prefix test
//     was meant to catch and did not.
//   - "127.5.5.5:8340", "[::1]:8340" — loopback, and the prefix test refused
//     to believe it. 127.0.0.0/8 is loopback in its entirety, and ::1 is the
//     IPv6 spelling.
//   - "runner.internal:8340" — a NAME. Only the literal "localhost" is
//     accepted: resolution is not a security boundary (it can change under
//     the process, and /etc/hosts is not an authorization system), so every
//     other name is treated as exposed even if it happens to resolve to
//     127.0.0.1 today.
//
// runnerd serves over TCP only — http.Server.ListenAndServe with an Addr —
// so there is no unix-socket form to accept here. A socket path fails
// SplitHostPort and lands on the fail-closed branch, which is the right
// answer while the address cannot be a socket: it would refuse a bind that
// runnerd cannot perform anyway.
func loopbackListen(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		// Includes "" (which http.Server reads as ":http", a wildcard bind),
		// bare hosts with no port, and anything that is not host:port at all.
		return false
	}
	if host == "" {
		return false // ":8340" — wildcard on every interface
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return false // a name other than localhost; see above
	}
	return ip.IsLoopback()
}

// errControlUnauthenticated is the startup refusal: the control surface would
// be reachable from other hosts with nothing in front of it.
//
// It is returned rather than logged so the decision is unit-testable without
// starting a process, and so the caller owns the exit.
var errControlUnauthenticated = errors.New("control API would be unauthenticated on a non-loopback address")

// controlAuthErr reports why the runner must refuse to start, or nil when the
// control surface is safe to serve.
//
// The surface behind this check executes caller-supplied flows, registers
// webhooks, starts benchmarks and reads ADR-0014 capture samples — so an
// unauthenticated off-host bind is remote code execution plus payload
// disclosure, not a hardening opportunity. It used to warn and serve anyway.
func controlAuthErr(listen string, haveUsers bool) error {
	if haveUsers || loopbackListen(listen) {
		return nil
	}
	return fmt.Errorf("%w: -listen %q. Either authenticate it — set SHIFT_RUNNER_USERS "+
		"(or -users) to \"user:bcrypt-hash:role;...\" with role admin|operator|viewer — or bind "+
		"loopback: SHIFT_LISTEN=127.0.0.1:8340. Binding loopback does NOT disable inbound traffic: "+
		"runners are private in every deployment and reach OUT to shift-gateway for public requests "+
		"(ADR-0038), so the gateway intake keeps working on a loopback bind",
		errControlUnauthenticated, listen)
}
