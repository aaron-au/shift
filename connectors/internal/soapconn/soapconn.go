// Package soapconn is the SOAP/XML connector: a single config-driven source
// verb, `call`, that POSTs a SOAP envelope to an endpoint and parses the XML
// response body into typed record batches. SOAP Faults are detected and
// surfaced as errors. Credentials arrive already-resolved as plaintext (the
// runner resolves {"$secret":...} refs before spawn — ADR-0010); this
// connector only tags secret fields in its schema and never logs them.
//
// The generic XML-element-tree → record.Builder mapping here (xml.go) is a
// deliberate seed for the engine's XML/EDI streaming format work (M1.5): a
// lossless, predictable element→map convention (attributes as "@name", text
// as "#text", repeated children as lists). WSDL operation discovery is a
// designed-but-deferred plain function (wsdl.go), a seed for ADR-0025.
package soapconn

import (
	"bytes"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/aaron-au/shift/sdk"
)

// Connector returns the soap connector definition. One canvas node, one verb
// (`call`), whose declared direction is source: it performs the request and
// emits the parsed response as records (ADR-0024).
func Connector() sdk.Connector {
	return sdk.Connector{
		Name:    "soap",
		Version: "0.4.0",
		// Bounds the ELEMENT COUNT of a response (TC-022). Width was the one
		// structural dimension neither max_response_bytes nor the depth cap
		// could see: measured, 1,600,101 wire bytes of `<a/>` allocated 421 MiB
		// and the call SUCCEEDED. This refuses input that was previously
		// accepted, so it is a behaviour change even though the config surface
		// only gains an optional max_response_elements (ADR-0047 6).
		//
		// 0.4.0 refuses basic auth to a plaintext http:// endpoint unless
		// allow_insecure_auth is set: a flow that used to open now fails at
		// Open, which is the only place a credential guard can work — a check
		// after the call has gone out is a report, not a guard.
		//
		// 0.3.0 added a second behaviour change: a fault reports its CODE and
		// withholds its faultstring, and a non-XML error response reports its
		// status without the body. Both are text the remote system wrote about
		// our records, and this error is stored durably by the hub, which never
		// holds payload (ADR-0016, TC-036).
		Compat: "behaviour-change",
		Meta: &sdk.ConnectorMeta{
			Description: "Call a SOAP/XML web service: POST an envelope (with ${param} placeholders) and parse the XML response into records. Faults surface as errors. SSRF-guarded.",
			Category:    "protocol",
			Icon:        "🧼",
			Tags:        []string{"soap", "xml", "wsdl", "web-service", "rpc"},
		},
		// `call` is a config-driven source: you give it an endpoint + envelope
		// template + params, it POSTs and emits the response body's elements as
		// records. There is no sink verb — a request-reply SOAP op is a source.
		Sources: map[string]func() sdk.SourceAction{
			"call": func() sdk.SourceAction { return &callSource{} },
		},
		Schemas: map[string][]byte{
			"call": []byte(callConfigSchema),
		},
	}
}

// callConfigSchema is the JSON Schema (draft-07 subset) for the `call` config.
// Secret-typed fields carry x-shift-secret so the studio offers a secret picker.
const callConfigSchema = `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "title": "SOAP call",
  "required": ["endpoint", "envelope_template"],
  "properties": {
    "endpoint": {"type": "string", "title": "Endpoint URL", "description": "SOAP service URL (http/https)"},
    "soap_action": {"type": "string", "title": "SOAPAction", "description": "SOAPAction header value (may be empty)"},
    "soap_version": {"type": "string", "title": "SOAP version", "enum": ["1.1", "1.2"], "default": "1.1"},
    "envelope_template": {"type": "string", "title": "Envelope template", "description": "SOAP envelope XML; ${name} placeholders are filled from params (values XML-escaped)"},
    "params": {"type": "object", "title": "Parameters", "description": "Values substituted into ${name} placeholders in the template", "additionalProperties": {"type": "string"}},
    "auth": {
      "type": "object",
      "title": "Basic authentication",
      "properties": {
        "username": {"type": "string", "title": "Username", "x-shift-secret": true},
        "password": {"type": "string", "title": "Password", "x-shift-secret": true}
      }
    },
    "allow_local": {"type": "boolean", "title": "Allow local/loopback and private/internal targets (SSRF guard off)", "description": "Only effective when the DEPLOYMENT permits it: an operator must set SHIFT_ALLOW_LOCAL_EGRESS=1 in the runner's environment. Without that, a flow setting this is refused when it is configured.", "default": false},
    "allow_insecure_auth": {"type": "boolean", "title": "Allow basic auth over plaintext http", "description": "Off by default: over http:// the password is readable by every hop and is the same on every call. Set only for an internal service where that is an accepted risk.", "default": false},
    "timeout_seconds": {"type": "integer", "title": "Timeout (seconds)", "description": "Bounds the whole call including reading the response body", "default": 60},
    "max_response_bytes": {"type": "integer", "title": "Max response size (bytes)", "description": "A response larger than this is rejected (never truncated)", "default": 16777216},
    "max_response_elements": {"type": "integer", "title": "Max response elements", "description": "Reject a response containing more XML elements than this; memory cost is per element, which the byte limit cannot see", "default": 100000}
  }
}`

// defaultMaxResponseBytes bounds how much of a response body is buffered for
// parsing (the tree is built in memory). SOAP is request-reply over a single
// bounded document, not a large stream, so buffering is appropriate — but the
// bound keeps a hostile/oversized response from exhausting memory. 16 MiB.
const defaultMaxResponseBytes = 16 << 20

// config is the `call` action configuration.
type config struct {
	Endpoint         string            `json:"endpoint"`
	SOAPAction       string            `json:"soap_action"`
	SOAPVersion      string            `json:"soap_version"`
	EnvelopeTemplate string            `json:"envelope_template"`
	Params           map[string]string `json:"params"`
	Auth             struct {
		Username string `json:"username"`
		Password string `json:"password"`
	} `json:"auth"`
	// AllowInsecureAuth permits Basic credentials over a plaintext http://
	// endpoint. Off by default and refused at Open rather than at the request,
	// because Basic auth is the password itself in a header: over http:// it
	// is readable by every hop, and it is the same password on every
	// subsequent call, so one observation is permanent access. A SOAP service
	// on http:// is common on an internal network, which is why the escape
	// hatch exists — it just has to be written down (see validate).
	AllowInsecureAuth bool `json:"allow_insecure_auth"`
	// AllowLocal REQUESTS internal-network targets — loopback, link-local,
	// unspecified, RFC1918/ULA private, and CGNAT (off by default: SSRF guard,
	// mirrors the http connector, issue #5). It is not a grant: the deployment
	// decides, via sdk.EnvAllowLocalEgress, and validate refuses the document
	// otherwise.
	AllowLocal bool `json:"allow_local"`
	// TimeoutSeconds bounds the WHOLE call — connect, redirects and every byte
	// of the response body (http.Client.Timeout), not just the headers. It is
	// what stops an endless or trickling endpoint from pinning a runner slot
	// forever (ADR-0005, TC-021), so it is always finite: zero or negative
	// takes the 60s default rather than meaning "no limit".
	TimeoutSeconds int `json:"timeout_seconds"`
	// MaxResponseBytes bounds the buffered response. Zero or negative takes
	// the default — "unlimited" is not expressible, deliberately.
	MaxResponseBytes int `json:"max_response_bytes"`
	// MaxResponseElements bounds the number of XML elements in a response.
	// Zero takes maxXMLElements. Width is the dimension neither the byte cap
	// nor the depth cap can see (TC-022).
	MaxResponseElements int `json:"max_response_elements,omitempty"`
}

func parseConfig(raw []byte, into *config) error {
	if err := json.Unmarshal(raw, into); err != nil {
		return fmt.Errorf("soap: bad config: %w", err)
	}
	return into.validate()
}

func (c *config) validate() error {
	if c.Endpoint == "" {
		return errors.New("soap: endpoint is required")
	}
	if c.EnvelopeTemplate == "" {
		return errors.New("soap: envelope_template is required")
	}
	// allow_local asks to switch the SSRF guard off; only the deployment can
	// say yes (sdk.EnvAllowLocalEgress).
	if err := sdk.RequireLocalEgress("soap", c.AllowLocal); err != nil {
		return err
	}
	if c.TimeoutSeconds <= 0 {
		c.TimeoutSeconds = 60
	}
	if c.MaxResponseBytes <= 0 {
		c.MaxResponseBytes = defaultMaxResponseBytes
	}
	switch c.SOAPVersion {
	case "", "1.1", "1.2":
	default:
		return fmt.Errorf("soap: unsupported soap_version %q (want 1.1 or 1.2)", c.SOAPVersion)
	}
	if err := c.checkAuthTransport(); err != nil {
		return err
	}
	return nil
}

// checkAuthTransport refuses to send Basic credentials over plaintext http://
// unless the flow says so. It fails at Open, before the first request: a
// credential sent once is disclosed, so a check that runs after the call has
// gone out is a report, not a guard.
func (c *config) checkAuthTransport() error {
	if c.Auth.Username == "" && c.Auth.Password == "" {
		return nil
	}
	u, err := url.Parse(c.Endpoint)
	if err != nil {
		return errors.New("soap: endpoint is not a valid URL")
	}
	if strings.EqualFold(u.Scheme, "https") || c.AllowInsecureAuth {
		return nil
	}
	return fmt.Errorf("soap: refusing to send basic auth to a %q endpoint: the "+
		"password travels in a header that every hop can read, and it is the same "+
		"password on every call. Use https, or set allow_insecure_auth for an "+
		"internal service where that is an accepted risk", u.Scheme)
}

// contentType returns the request Content-Type for the configured SOAP version.
func (c *config) contentType() string {
	if c.SOAPVersion == "1.2" {
		return "application/soap+xml; charset=utf-8"
	}
	return "text/xml; charset=utf-8"
}

// apply sets the SOAP headers and Basic auth on the outbound request.
func (c *config) apply(req *http.Request) {
	req.Header.Set("Content-Type", c.contentType())
	// SOAP 1.1 requires a (possibly empty) quoted SOAPAction header. For 1.2
	// the action rides in the Content-Type action parameter, but a redundant
	// header is harmless and some gateways still read it.
	req.Header.Set("SOAPAction", quoteAction(c.SOAPAction))
	if c.Auth.Username != "" || c.Auth.Password != "" {
		req.SetBasicAuth(c.Auth.Username, c.Auth.Password)
	}
}

// quoteAction wraps a SOAPAction in double quotes if not already quoted.
func quoteAction(a string) string {
	if strings.HasPrefix(a, `"`) && strings.HasSuffix(a, `"`) {
		return a
	}
	return `"` + a + `"`
}

// varRe matches ${name} and $name placeholders (word chars only).
var varRe = regexp.MustCompile(`\$\{(\w+)\}|\$(\w+)`)

// renderEnvelope substitutes ${name}/$name placeholders in the template with
// XML-escaped values from params. Unknown placeholders are left verbatim so a
// literal '$' in the template survives. Escaping prevents a param value from
// injecting markup into the envelope.
func renderEnvelope(tmpl string, params map[string]string) (string, error) {
	var outErr error
	out := varRe.ReplaceAllStringFunc(tmpl, func(m string) string {
		name := strings.Trim(m, "${}")
		v, ok := params[name]
		if !ok {
			return m
		}
		var buf bytes.Buffer
		if err := xml.EscapeText(&buf, []byte(v)); err != nil {
			outErr = fmt.Errorf("soap: escaping param %q: %w", name, err)
			return m
		}
		return buf.String()
	})
	if outErr != nil {
		return "", outErr
	}
	return out, nil
}

// cgNAT is the RFC 6598 carrier-grade-NAT range (100.64.0.0/10), NOT covered by
// net.IP.IsPrivate but an internal-network range (and it hosts some cloud
// metadata endpoints), so the SSRF guard blocks it alongside RFC1918/ULA.
var cgNAT = func() *net.IPNet { _, n, _ := net.ParseCIDR("100.64.0.0/10"); return n }()

// client builds an http.Client whose dialer refuses internal-network targets
// unless AllowLocal is set: loopback, link-local (incl. 169.254.169.254 cloud
// metadata), unspecified, RFC1918/ULA private ranges, and CGNAT. The check runs
// post-resolution on the concrete dialed IP, so a DNS name — or a rebind —
// cannot smuggle a blocked IP past it. Mirrors the http connector's SSRF guard;
// default-deny is safe for a multi-tenant cloud hub, and a self-hosted runner
// targeting an internal service sets allow_local (issue #5).
func (c *config) client() *http.Client {
	dialer := &net.Dialer{
		Timeout: 30 * time.Second,
		Control: func(_, address string, _ syscall.RawConn) error {
			if c.AllowLocal {
				return nil
			}
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			ip := net.ParseIP(host)
			if ip == nil {
				return fmt.Errorf("soap: unresolvable address %q", host)
			}
			switch {
			case ip.IsLoopback(), ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast(), ip.IsUnspecified():
				return fmt.Errorf("soap: refusing %s (loopback/link-local; set allow_local, and the deployment must grant %s)", ip, sdk.EnvAllowLocalEgress)
			case ip.IsPrivate(), cgNAT.Contains(ip):
				return fmt.Errorf("soap: refusing %s (private/internal range; set allow_local, and the deployment must grant %s)", ip, sdk.EnvAllowLocalEgress)
			}
			return nil
		},
	}
	return &http.Client{
		Timeout: time.Duration(c.TimeoutSeconds) * time.Second,
		Transport: &http.Transport{
			DialContext:         dialer.DialContext,
			MaxIdleConns:        4,
			IdleConnTimeout:     60 * time.Second,
			ForceAttemptHTTP2:   true,
			TLSHandshakeTimeout: 15 * time.Second,
		},
	}
}
