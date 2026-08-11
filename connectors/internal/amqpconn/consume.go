package amqpconn

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/aaron-au/shift/engine/record"
)

// consumeSource drains messages from a queue, emitting one record per message:
// {body, routing_key, exchange, headers, delivery_tag}. body is the message
// payload parsed into a typed value when it is valid JSON, otherwise the raw
// bytes as a string.
//
// Termination is guaranteed: GetNext uses basic.get semantics (never blocks),
// so a drained queue reports empty and the source returns io.EOF; max_messages
// caps the total. The source therefore never waits for future deliveries — it
// is a bounded pull, matching the engine's pull-pipeline contract.
//
// # When a message is acknowledged
//
// An ack is a deletion. Acking a message as its record enters the batch — what
// this source used to do — means a sink failure, a task timeout or a killed
// runner destroys messages that were never delivered anywhere: at-MOST-once, on
// a platform whose contract is at-least-once with idempotency keys (ADR-0002).
// The failure is silent, because the flow reports the error it already had.
//
// So acks are HELD and flushed in Close, and only when the stream ended
// cleanly. "Cleanly" is the strongest signal available to a connector: the
// engine's checkpoint channel runs one way (ADR-0037 — the connector reports a
// position, the runner decides when to persist it), so nothing tells a source
// that the terminal sink committed. What a source does see is its own Pull
// stream: when the runner's pipeline fails, the runner tears the stream down
// and the gRPC context is cancelled, which is what `ended` and `ctx` below
// check. Messages then stay unacknowledged, the broker redelivers them on the
// next connection, and the duplicate is handled the way every other
// at-least-once duplicate on this platform is.
//
// The residual window is the frames still in flight when a runner dies
// between the connector's last Send and the sink's commit. Closing it needs an
// ack-back on the connector protocol, which is a protocol change (ADR-0007)
// and is recorded rather than pretended away — `ack_mode: "on-read"` restores
// the old behaviour for a caller who prefers throughput to that guarantee.
type consumeSource struct {
	cfg     Config
	dial    consumeDialer // nil in production → bound to the real dialer in Open
	ch      consumeChannel
	batch   *record.Batch
	scratch *record.Batch // reused to parse each JSON body before copying in
	emitted int
	done    bool

	// ctx is the Pull stream's context, kept so Close can tell a torn-down
	// stream (do not ack) from an ordinary end of run (ack).
	ctx context.Context //nolint:containedctx // Close carries no ctx of its own; this is the signal it needs
	// pending holds one ack per delivered-but-unacknowledged message, in
	// delivery order.
	pending []func() error
	// ended records that the source reached its own end — a drained queue or
	// a configured cap — rather than stopping because something went wrong.
	ended bool
}

// Ack modes.
const (
	// ackOnComplete holds acks until the run ends cleanly (default).
	ackOnComplete = "on-complete"
	// ackOnRead acks each message as it is read: faster, and loses messages
	// that were read but never delivered downstream.
	ackOnRead = "on-read"
)

// defaultMaxUnacked bounds held acks under on-complete. Chosen to be far above
// any ordinary batch and far below the point where a broker starts caring: a
// queue with more than this waiting is drained over several runs, which is
// what a bounded pull source is supposed to do anyway.
const defaultMaxUnacked = 10_000

func (s *consumeSource) Open(ctx context.Context, config []byte) error {
	if err := json.Unmarshal(config, &s.cfg); err != nil {
		return fmt.Errorf("amqp: bad config: %w", err)
	}
	if err := s.cfg.validateConn(); err != nil {
		return err
	}
	if s.cfg.Queue == "" {
		return errors.New("amqp: queue is required for consume")
	}
	if s.cfg.Prefetch <= 0 {
		s.cfg.Prefetch = defaultPrefetch
	}
	switch s.cfg.AckMode {
	case "":
		s.cfg.AckMode = ackOnComplete
	case ackOnComplete, ackOnRead:
	default:
		// Refused rather than defaulted: a typo'd ack mode silently falling
		// back to either policy is a data-loss decision made by a misspelling.
		return fmt.Errorf("amqp: ack_mode %q is not one of %q, %q",
			s.cfg.AckMode, ackOnComplete, ackOnRead)
	}
	if s.cfg.MaxUnacked <= 0 {
		s.cfg.MaxUnacked = defaultMaxUnacked
	}
	if s.dial == nil {
		s.dial = dialConsume
	}
	ch, err := s.dial(ctx, &s.cfg)
	if err != nil {
		return err
	}
	s.ch = ch
	s.batch = record.NewBatch()
	s.scratch = record.NewBatch()
	return nil
}

func (s *consumeSource) Next(ctx context.Context) (*record.Batch, error) {
	s.ctx = ctx
	if s.done {
		return nil, io.EOF
	}
	if s.atLimit() || s.atUnackedLimit() {
		s.done, s.ended = true, true
		return nil, io.EOF
	}
	s.batch.Reset()
	for s.batch.Len() < s.cfg.Prefetch && !s.atLimit() && !s.atUnackedLimit() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		d, ok, err := s.ch.GetNext(ctx)
		if err != nil {
			return nil, fmt.Errorf("amqp: get from queue %q: %w", s.cfg.Queue, err)
		}
		if !ok { // queue drained — no more messages available now
			s.done, s.ended = true, true
			break
		}
		s.appendRecord(d)
		if err := s.take(d); err != nil {
			return nil, err
		}
		s.emitted++
	}
	if s.batch.Len() == 0 {
		s.ended = true
		return nil, io.EOF
	}
	return s.batch, nil
}

// take records a delivery's acknowledgement — immediately under on-read, held
// until Close under on-complete.
func (s *consumeSource) take(d delivery) error {
	if d.Ack == nil {
		return nil
	}
	if s.cfg.AckMode == ackOnRead {
		if err := d.Ack(); err != nil {
			return fmt.Errorf("amqp: ack delivery %d: %w", d.DeliveryTag, err)
		}
		return nil
	}
	s.pending = append(s.pending, d.Ack)
	return nil
}

// atUnackedLimit reports whether the held-ack bound has been reached. Only
// on-complete holds acks, so on-read never stops for this.
func (s *consumeSource) atUnackedLimit() bool {
	return s.cfg.AckMode == ackOnComplete && len(s.pending) >= s.cfg.MaxUnacked
}

// Close acknowledges the run's messages, but only if the run ended cleanly:
// the source reached the end of its own work AND the Pull stream was not torn
// down under it. Anything else leaves the messages unacknowledged, so the
// broker redelivers them (see the type comment).
func (s *consumeSource) Close() error {
	var ackErr error
	if s.shouldAck() {
		for _, ack := range s.pending {
			if err := ack(); err != nil && ackErr == nil {
				// Report the first failure and keep going: the rest of the
				// batch is independent, and an ack that cannot be delivered
				// costs a redelivery, not a message.
				ackErr = fmt.Errorf("amqp: ack on close: %w", err)
			}
		}
	}
	s.pending = nil
	if s.ch != nil {
		if err := s.ch.Close(); err != nil && ackErr == nil {
			return err
		}
	}
	return ackErr
}

// shouldAck reports whether the held acks may be delivered.
func (s *consumeSource) shouldAck() bool {
	if len(s.pending) == 0 || !s.ended {
		return false
	}
	// A cancelled stream context is how a source learns the runner tore the
	// run down — the pipeline failed, the task timed out, or the runner is
	// draining. None of those mean the records were delivered.
	return s.ctx == nil || s.ctx.Err() == nil
}

// atLimit reports whether the configured max_messages cap has been reached (0
// means no cap — drain the queue).
func (s *consumeSource) atLimit() bool {
	return s.cfg.MaxMessages > 0 && s.emitted >= s.cfg.MaxMessages
}

// appendRecord builds one message record into s.batch.
func (s *consumeSource) appendRecord(d delivery) {
	// Parse the body first (into the scratch batch) so the map below can be
	// built in a single uninterrupted pass.
	bodyVal, structured := s.decodeBody(d.Body)

	bld := s.batch.Builder()
	bld.BeginMap()

	bld.KeyLiteral("body")
	if structured {
		// CopyValue is the sanctioned way to move a value across batches; the
		// scratch batch is reused for the next message.
		bld.Value(record.CopyValue(s.batch, bodyVal))
	} else {
		bld.String(d.Body)
	}

	bld.KeyLiteral("routing_key")
	bld.StringLiteral(d.RoutingKey)

	bld.KeyLiteral("exchange")
	bld.StringLiteral(d.Exchange)

	bld.KeyLiteral("headers")
	buildHeaders(bld, d.Headers)

	bld.KeyLiteral("delivery_tag")
	bld.Int(int64(d.DeliveryTag)) //nolint:gosec // G115: AMQP delivery tag is a per-channel monotonic counter, never exceeds int64

	bld.EndMap()
	s.batch.Append(bld.Finish())
}

// decodeBody parses body into a typed record value when it is valid JSON,
// returning (value, true). Otherwise it returns (_, false) and the caller
// stores the raw bytes as a string. The value lives in s.scratch and must be
// copied before the next call.
func (s *consumeSource) decodeBody(body []byte) (record.Value, bool) {
	if len(body) == 0 || !json.Valid(body) {
		return record.Value{}, false
	}
	s.scratch.Reset()
	bld := s.scratch.Builder()
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.UseNumber()
	if err := buildJSONValue(dec, bld, maxBodyDepth); err != nil {
		// Depth guard tripped (or an unexpected shape): fall back to string.
		return record.Value{}, false
	}
	return bld.Finish(), true
}

// buildHeaders emits an AMQP header table as a record map. Header values are
// small metadata; each is written via a scalar type switch, and any nested or
// unrecognised value is stringified so the record stays a flat, typed map
// without map[string]interface{} leaking onto the data path.
func buildHeaders(bld *record.Builder, h map[string]any) {
	bld.BeginMap()
	for k, v := range h {
		bld.KeyLiteral(k)
		switch t := v.(type) {
		case string:
			bld.StringLiteral(t)
		case []byte:
			bld.String(t)
		case bool:
			bld.Bool(t)
		case int:
			bld.Int(int64(t))
		case int8:
			bld.Int(int64(t))
		case int16:
			bld.Int(int64(t))
		case int32:
			bld.Int(int64(t))
		case int64:
			bld.Int(t)
		case float32:
			bld.Float(float64(t))
		case float64:
			bld.Float(t)
		case nil:
			bld.Null()
		default:
			bld.StringLiteral(fmt.Sprintf("%v", t))
		}
	}
	bld.EndMap()
}

// buildJSONValue drives a token stream from dec into bld, constructing a typed
// record value without an intermediate map[string]interface{}. depth bounds
// nesting; exceeding it is an error so the caller can fall back to a string.
func buildJSONValue(dec *json.Decoder, bld *record.Builder, depth int) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	return buildFromToken(dec, bld, tok, depth)
}

func buildFromToken(dec *json.Decoder, bld *record.Builder, tok json.Token, depth int) error {
	switch t := tok.(type) {
	case json.Delim:
		if depth <= 0 {
			return errors.New("amqp: json body nesting too deep")
		}
		switch t {
		case '{':
			bld.BeginMap()
			for dec.More() {
				keyTok, err := dec.Token()
				if err != nil {
					return err
				}
				key, ok := keyTok.(string)
				if !ok {
					return errors.New("amqp: non-string object key")
				}
				bld.KeyLiteral(key)
				if err := buildJSONValue(dec, bld, depth-1); err != nil {
					return err
				}
			}
			if _, err := dec.Token(); err != nil { // consume '}'
				return err
			}
			bld.EndMap()
		case '[':
			bld.BeginList()
			for dec.More() {
				if err := buildJSONValue(dec, bld, depth-1); err != nil {
					return err
				}
			}
			if _, err := dec.Token(); err != nil { // consume ']'
				return err
			}
			bld.EndList()
		default:
			return fmt.Errorf("amqp: unexpected delimiter %q", t)
		}
	case string:
		bld.StringLiteral(t)
	case json.Number:
		if n, err := t.Int64(); err == nil {
			bld.Int(n)
		} else {
			f, err := t.Float64()
			if err != nil {
				return err
			}
			bld.Float(f)
		}
	case bool:
		bld.Bool(t)
	case nil:
		bld.Null()
	default:
		return fmt.Errorf("amqp: unsupported json token %T", t)
	}
	return nil
}
