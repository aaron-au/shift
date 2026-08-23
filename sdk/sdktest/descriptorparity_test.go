package sdktest_test

import (
	"context"
	"testing"

	"github.com/aaron-au/shift/sdk"
	"github.com/aaron-au/shift/sdk/sdktest"
)

// TestBothDescriptorPathsAgree pins the property the ADR-0018 supply chain
// rests on: a connector binary has ONE description, whichever way you ask it.
//
// There are two ways. `<binary> describe` serialises the descriptor struct
// whole. `host.Describe` calls the gRPC `Describe` RPC and REASSEMBLES a
// descriptor from the response, field by field. The canonical bytes of the two
// are hashed into `consign.Manifest.DescriptorDigest` and signed.
//
// So a field the RPC path forgets does not fail anything. It produces a second
// descriptor that is internally consistent, canonicalizes cleanly, and signs
// validly — over a different description of the same binary. Nothing
// downstream can detect it, because each half is correct on its own. That is
// the same shape as the TC-036 payload leak: every step individually right.
//
// It happened: `ConnectionSchema` (ADR-0034) was carried by the struct path
// and silently dropped by the RPC path from the day it was added until
// 2026-08-23, because `DescribeResponse` had no field for it. It was latent
// only because no shipped connector had set one yet.
//
// The pre-existing parity test covers the case where the field is ABSENT,
// which is why it never caught this. This one sets every optional field.
func TestBothDescriptorPathsAgree(t *testing.T) {
	c := sdk.Connector{
		Name:    "parity",
		Version: "1.2.3",
		Sources: map[string]func() sdk.SourceAction{
			"read": func() sdk.SourceAction { return &countSource{n: 1} },
		},
		Sinks: map[string]func() sdk.SinkAction{
			"write": func() sdk.SinkAction { return &collectSink{} },
		},
		Schemas: map[string][]byte{
			"read":  []byte(`{"type":"object","properties":{"path":{"type":"string"}}}`),
			"write": []byte(`{"type":"object","properties":{"mode":{"type":"string"}}}`),
		},
		// The two optional blocks. Both must survive the round trip.
		ConnectionSchema: []byte(`{"type":"object","properties":{"host":{"type":"string"},"port":{"type":"integer"}}}`),
		Meta: &sdk.ConnectorMeta{
			Description: "a connector that exists to be described",
			Category:    "test",
			Icon:        "🧪",
			Tags:        []string{"parity", "adr-0018"},
			DocsURL:     "https://example.invalid/docs",
		},
	}

	// Path A: the struct, as the `describe` CLI mode serialises it.
	direct, err := sdk.CanonicalDescriptor(sdk.BuildDescriptor(c))
	if err != nil {
		t.Fatalf("canonicalizing the built descriptor: %v", err)
	}

	// Path B: over the wire and reassembled, as publisher tooling extracts it.
	p := sdktest.Serve(t, c)
	viaRPC, err := p.Describe(context.Background())
	if err != nil {
		t.Fatalf("Describe: %v", err)
	}
	overWire, err := sdk.CanonicalDescriptor(viaRPC)
	if err != nil {
		t.Fatalf("canonicalizing the RPC descriptor: %v", err)
	}

	if string(direct) != string(overWire) {
		t.Fatalf("the two descriptor paths disagree, so the same binary would sign two different digests:\n"+
			"  describe CLI: %s\n"+
			"  Describe RPC: %s", direct, overWire)
	}

	// Assert the connection schema specifically, so the test still says
	// something if canonicalization is ever changed to drop unknown fields on
	// both sides at once — which would make the comparison above pass while
	// losing the data.
	if len(viaRPC.ConnectionSchema) == 0 {
		t.Error("the RPC path returned no connection schema; this is the exact defect the test exists for")
	}
	if viaRPC.Meta == nil || viaRPC.Meta.Icon != "🧪" {
		t.Errorf("the RPC path lost metadata: %+v", viaRPC.Meta)
	}
}
