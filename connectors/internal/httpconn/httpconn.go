// Package httpconn is the HTTP connector: a streaming source (GET a URL,
// parse the NDJSON/JSON response into batches without buffering the body)
// and a sink (POST each batch as NDJSON).
package httpconn

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"syscall"
	"time"

	"github.com/aaron-au/shift/sdk"
)

// Connector returns the http connector definition.
func Connector() sdk.Connector {
	return sdk.Connector{
		Name:    "http",
		Version: "0.3.0",
		// behaviour-change, not compatible, on two counts. The config only
		// GAINED an optional field, but (a) the connector no longer lets the
		// transport inflate a gzip response without limit — a response that
		// used to stream now fails if it inflates past
		// max_decompression_ratio (default 100x), and a Content-Encoding we
		// never offered is refused instead of being handed to the parser; and
		// (b) a non-2xx error no longer quotes the response BODY, only the
		// status. That body is payload and this error is stored durably by the
		// hub, which never holds payload (ADR-0016, TC-036). Same config,
		// different behaviour — which is exactly what this class is for
		// (ADR-0047).
		Compat: "behaviour-change",
		Meta: &sdk.ConnectorMeta{
			Description: "Stream records from an HTTP GET (NDJSON) and POST records to an HTTP endpoint. SSRF-guarded.",
			Category:    "protocol",
			Icon:        "🌐",
			Tags:        []string{"http", "rest", "api", "ndjson"},
		},
		Sources: map[string]func() sdk.SourceAction{
			"get": func() sdk.SourceAction { return &getSource{} },
		},
		Sinks: map[string]func() sdk.SinkAction{
			"post": func() sdk.SinkAction { return &postSink{} },
		},
		// get and post share commonConfig, so one schema covers both
		// (ADR-0018). Secret-typed fields carry x-shift-secret so the
		// studio builder offers a secret picker for them.
		Schemas: map[string][]byte{
			"get":  []byte(configSchema),
			"post": []byte(configSchema),
		},
	}
}

// configSchema is the JSON Schema (draft-07 subset) for commonConfig.
const configSchema = `{
  "$schema": "http://json-schema.org/draft-07/schema#",
  "type": "object",
  "title": "HTTP request",
  "required": ["url"],
  "properties": {
    "url": {"type": "string", "title": "URL", "description": "Target URL (http/https)"},
    "headers": {"type": "object", "title": "Headers", "additionalProperties": {"type": "string"}},
    "auth": {
      "type": "object",
      "title": "Authentication",
      "properties": {
        "type": {"type": "string", "title": "Type", "enum": ["", "basic", "bearer"]},
        "user": {"type": "string", "title": "User"},
        "pass": {"type": "string", "title": "Password", "x-shift-secret": true},
        "token": {"type": "string", "title": "Token", "x-shift-secret": true}
      }
    },
    "allow_local": {"type": "boolean", "title": "Allow local/loopback and private/internal targets (SSRF guard off)", "description": "Only effective when the DEPLOYMENT permits it: an operator must set SHIFT_ALLOW_LOCAL_EGRESS=1 in the runner's environment. Without that, a flow setting this is refused when it is configured.", "default": false},
    "timeout_seconds": {"type": "integer", "title": "Timeout (seconds)", "description": "Bounds the whole request including reading the response body", "default": 300},
    "max_decompression_ratio": {"type": "integer", "title": "Max decompression ratio", "description": "Refuse a gzip response that inflates to more than this many bytes per wire byte", "default": 100}
  }
}`

// commonConfig is shared by source and sink.
type commonConfig struct {
	URL     string            `json:"url"`
	Headers map[string]string `json:"headers"`
	// Auth: {"type":"basic","user":..,"pass":..} or
	// {"type":"bearer","token":..}.
	Auth struct {
		Type  string `json:"type"`
		User  string `json:"user"`
		Pass  string `json:"pass"`
		Token string `json:"token"`
	} `json:"auth"`
	// AllowLocal REQUESTS internal-network targets — loopback, link-local,
	// unspecified, RFC1918/ULA private, and CGNAT (off by default: SSRF guard,
	// ADR-0007, issue #5). It is not a grant: the deployment decides, via
	// sdk.EnvAllowLocalEgress, and validate refuses the document otherwise.
	AllowLocal bool `json:"allow_local"`
	// TimeoutSeconds bounds the WHOLE request — connect, redirects and every
	// byte of the response body (http.Client.Timeout), not just the headers.
	// It is the bound that stops an endless or trickling source from pinning a
	// runner slot forever (ADR-0005), so it is always finite: a zero or
	// negative value takes the 300s default rather than meaning "no limit".
	TimeoutSeconds int `json:"timeout_seconds"`
	// MaxDecompressionRatio bounds inflated bytes per wire byte of a gzip
	// response (default 100). See decompress.go for why a ratio, and why 100.
	MaxDecompressionRatio int `json:"max_decompression_ratio"`
}

func (c *commonConfig) validate() error {
	if c.URL == "" {
		return errors.New("http: url is required")
	}
	// allow_local asks to switch the SSRF guard off; only the deployment can
	// say yes (sdk.EnvAllowLocalEgress). Checked here rather than in the
	// dialer so the flow is refused when it is configured, with an error that
	// names what an operator has to change.
	if err := sdk.RequireLocalEgress("http", c.AllowLocal); err != nil {
		return err
	}
	if c.TimeoutSeconds <= 0 {
		c.TimeoutSeconds = 300
	}
	switch c.Auth.Type {
	case "", "basic", "bearer":
	default:
		return fmt.Errorf("http: unknown auth type %q", c.Auth.Type)
	}
	return nil
}

func (c *commonConfig) apply(req *http.Request) {
	for k, v := range c.Headers {
		req.Header.Set(k, v)
	}
	switch c.Auth.Type {
	case "basic":
		req.SetBasicAuth(c.Auth.User, c.Auth.Pass)
	case "bearer":
		req.Header.Set("Authorization", "Bearer "+c.Auth.Token)
	}
}

// cgNAT is the RFC 6598 carrier-grade-NAT range (100.64.0.0/10). It is NOT
// covered by net.IP.IsPrivate but is an internal-network range (and hosts
// Alibaba/Oracle cloud metadata at 100.100.100.200), so the SSRF guard blocks
// it alongside the RFC1918/ULA ranges IsPrivate does cover.
var cgNAT = func() *net.IPNet { _, n, _ := net.ParseCIDR("100.64.0.0/10"); return n }()

// client builds an http.Client whose dialer refuses internal-network targets
// unless AllowLocal is set: loopback, link-local (incl. 169.254.169.254 cloud
// metadata), unspecified, RFC1918/ULA private ranges, and CGNAT. The check runs
// post-resolution on the concrete dialed IP (and on redirect targets), so a DNS
// name — or a rebind — cannot smuggle a blocked IP past it. This is the core
// SSRF guard; default-deny is safe for a multi-tenant cloud hub, and a
// self-hosted runner that legitimately targets internal services sets
// allow_local (issue #5).
func (c *commonConfig) client() *http.Client {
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
				return fmt.Errorf("http: unresolvable address %q", host)
			}
			switch {
			case ip.IsLoopback(), ip.IsLinkLocalUnicast(), ip.IsLinkLocalMulticast(), ip.IsUnspecified():
				return fmt.Errorf("http: refusing %s (loopback/link-local; set allow_local, and the deployment must grant %s)", ip, sdk.EnvAllowLocalEgress)
			case ip.IsPrivate(), cgNAT.Contains(ip):
				return fmt.Errorf("http: refusing %s (private/internal range; set allow_local, and the deployment must grant %s)", ip, sdk.EnvAllowLocalEgress)
			}
			return nil
		},
	}
	return &http.Client{
		// Timeout covers connect, redirects AND reading the response body, so
		// it is what terminates an endless or trickling source. validate()
		// guarantees it is non-zero (TC-021).
		Timeout: time.Duration(c.TimeoutSeconds) * time.Second,
		Transport: &http.Transport{
			DialContext:     dialer.DialContext,
			MaxIdleConns:    4,
			IdleConnTimeout: 60 * time.Second,
			// The transport must not negotiate compression on its own: when it
			// does, it also inflates the response transparently and unbounded,
			// which is a decompression path we never opted into and cannot
			// meter (TC-020). The source asks for gzip itself and decodes it
			// through decodeBody's ratio bound instead.
			DisableCompression:  true,
			ForceAttemptHTTP2:   true,
			TLSHandshakeTimeout: 15 * time.Second,
		},
	}
}

func parseConfig[T any](config []byte, into *T) error {
	if err := json.Unmarshal(config, into); err != nil {
		return fmt.Errorf("http: bad config: %w", err)
	}
	return nil
}
