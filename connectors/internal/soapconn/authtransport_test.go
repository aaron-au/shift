package soapconn

// Basic auth is the password itself, in a header, on every call. Over http://
// one observation on any hop is permanent access, so the refusal happens at
// Open — a check that runs after the request has gone out is a report, not a
// guard.

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

func openAuthCall(t *testing.T, cfg string) error {
	t.Helper()
	s := &callSource{}
	return s.Open(context.Background(), []byte(cfg))
}

const authEnvelope = `<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/"><soap:Body/></soap:Envelope>`

func authConfig(endpoint string, extra string) string {
	return fmt.Sprintf(`{"endpoint":%q,"envelope_template":%q,"allow_local":true,
	  "auth":{"username":"svc","password":"hunter2"}%s}`, endpoint, authEnvelope, extra)
}

func TestBasicAuthOverPlaintextIsRefused(t *testing.T) {
	allowLocalEgress(t)
	err := openAuthCall(t, authConfig("http://internal.example/svc", ""))
	if err == nil {
		t.Fatal("credentials were accepted for a plaintext endpoint; they would " +
			"have been on the wire before anything could object")
	}
	if !strings.Contains(err.Error(), "allow_insecure_auth") {
		t.Errorf("error = %v, want it to name the way out", err)
	}
	// The refusal must not quote the credential it was protecting.
	if strings.Contains(err.Error(), "hunter2") || strings.Contains(err.Error(), "svc") {
		t.Errorf("the refusal echoed the credential: %v", err)
	}
}

func TestBasicAuthOverPlaintextIsAllowedWhenSaidSo(t *testing.T) {
	allowLocalEgress(t)
	if err := openAuthCall(t, authConfig("http://internal.example/svc", `,"allow_insecure_auth":true`)); err != nil {
		t.Fatalf("open with allow_insecure_auth = %v, want it accepted", err)
	}
}

func TestBasicAuthOverHTTPSIsFine(t *testing.T) {
	allowLocalEgress(t)
	if err := openAuthCall(t, authConfig("https://partner.example/svc", "")); err != nil {
		t.Fatalf("open over https = %v", err)
	}
}

// The guard is about CREDENTIALS, not about http. An unauthenticated call to
// a plaintext endpoint discloses nothing reusable and stays legal.
func TestPlaintextWithoutCredentialsIsUntouched(t *testing.T) {
	allowLocalEgress(t)
	cfg := fmt.Sprintf(`{"endpoint":"http://internal.example/svc","envelope_template":%q,"allow_local":true}`, authEnvelope)
	if err := openAuthCall(t, cfg); err != nil {
		t.Fatalf("open without credentials = %v, want it accepted", err)
	}
}
