package httpconn

import (
	"context"
	"fmt"
	"net/http"
	"strings"

	"github.com/aaron-au/shift/connectors/internal/decompress"
	"github.com/aaron-au/shift/engine/format/ndjson"
	"github.com/aaron-au/shift/engine/record"
)

// recordReader is the reader surface getSource selects at runtime (NDJSON
// line reader vs standard-JSON reader) based on the response Content-Type.
type recordReader interface {
	Next(context.Context) (*record.Batch, error)
	Close() error
}

// getSource GETs a URL and streams the response body into record batches.
// The body is parsed incrementally — it is never buffered whole.
type getSource struct {
	cfg    commonConfig
	client *http.Client
	resp   *http.Response
	reader recordReader
	// limiter is non-nil when the response was gzipped; it is consulted on
	// every reader failure so a compression bomb is reported as one.
	limiter *decompress.Reader
}

func (s *getSource) Open(_ context.Context, config []byte) error {
	if err := parseConfig(config, &s.cfg); err != nil {
		return err
	}
	if err := s.cfg.validate(); err != nil {
		return err
	}
	s.client = s.cfg.client()
	return nil
}

func (s *getSource) Next(ctx context.Context) (*record.Batch, error) {
	if s.resp == nil {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.URL, nil)
		if err != nil {
			return nil, fmt.Errorf("http: %w", err)
		}
		s.cfg.apply(req)
		req.Header.Set("Accept", "application/x-ndjson, application/json")
		// We ask for gzip explicitly because the transport no longer does
		// (DisableCompression) — a well-behaved endpoint keeps its bandwidth
		// saving, and decodeBody meters the inflation (TC-020).
		req.Header.Set("Accept-Encoding", acceptEncoding)
		resp, err := s.client.Do(req)
		if err != nil {
			return nil, fmt.Errorf("http: get %s: %w", s.cfg.URL, err)
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			// The status is metadata and is reported; the BODY is not, however
			// useful it looks. An error body routinely echoes the record that
			// was rejected ("invalid email: bob@example.com"), and this error
			// becomes the runner's execution report, which the hub stores
			// durably — and the hub never holds payload (ADR-0016). Same rule
			// as engine/record/parseerr.go and the starlark backtrace
			// (ADR-0052 §8).
			_ = resp.Body.Close()
			return nil, fmt.Errorf("http: get %s: status %d", s.cfg.URL, resp.StatusCode)
		}
		body, bounded, err := s.cfg.decodeBody(resp)
		if err != nil {
			_ = resp.Body.Close()
			return nil, err
		}
		s.resp = resp
		s.limiter = bounded
		// Pick the parser by Content-Type: an NDJSON stream keeps the strict
		// line reader (tight per-line memory bound); anything else (typical REST
		// application/json — an array or a single object) uses the streaming JSON
		// reader. Both stream; neither buffers the whole body.
		if ct := resp.Header.Get("Content-Type"); strings.Contains(ct, "ndjson") {
			s.reader = ndjson.NewReader(body, ndjson.ReaderOptions{})
		} else {
			s.reader = ndjson.NewJSONReader(body, ndjson.ReaderOptions{})
		}
	}
	b, err := s.reader.Next(ctx) // io.EOF surfaces naturally at stream end
	if err != nil && s.limiter != nil {
		// Checked on io.EOF too, not just on failure: a stream cut short by the
		// ratio bound must never be mistaken for a stream that ended.
		if lerr := s.limiter.Tripped(); lerr != nil {
			return nil, lerr
		}
	}
	return b, err
}

func (s *getSource) Close() error {
	if s.resp != nil {
		return s.resp.Body.Close()
	}
	return nil
}
