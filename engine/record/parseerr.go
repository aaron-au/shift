package record

import "errors"

// The parse errors below name the KIND that was wanted and never the text
// that was given.
//
// Their input is payload. A value that fails to parse does so inside a
// format reader or a coerce operator, and that error is wrapped with the
// field name and position by its caller, returned as a *stream.OpError,
// reported by the runner to the hub, and stored durably in `tasks.error`
// and `task_attempts.error`. The hub never holds payload (ADR-0016), so a
// value quoted into a parse error is a payload leak with a long half-life:
// it survives in the control plane after the run that produced it is gone.
//
// This is the same rule that strips the starlark backtrace before an
// execution report leaves the runner (ADR-0052 §8), applied to every parse
// on the data path rather than to one step type.
//
// What remains is enough to act on. The field name, the column, the row
// number and the target kind all come from the flow document or the input's
// structure, not from its data, so they are named freely — they are what
// locates the rule that rejected the record. The offending VALUE is visible
// in the test-mode sampler, which is runner-only, bounded, redacted and
// ephemeral (ADR-0014).
//
// They are sentinels rather than formatted errors for a second reason: a
// column of a million bad cells then costs no allocations to reject, and
// `errors.Is` gives a caller a machine-readable reason (which ADR-0053's
// @verify step needs) without parsing English.
var (
	// ErrNotInt reports text that is not a base-10 integer.
	ErrNotInt = errors.New("not an int")
	// ErrNotFloat reports text that is not a floating-point number.
	ErrNotFloat = errors.New("not a float")
	// ErrNotBool reports text that is not one of the accepted booleans.
	ErrNotBool = errors.New("not a bool")
	// ErrNotDecimal reports text that is not exact decimal notation.
	ErrNotDecimal = errors.New("not a decimal")
	// ErrNotTimestamp reports text that is not an RFC 3339 instant.
	ErrNotTimestamp = errors.New("not an RFC 3339 timestamp")
	// ErrNotDate reports text that is not a YYYY-MM-DD calendar date.
	ErrNotDate = errors.New("not a YYYY-MM-DD date")
	// ErrNotTime reports text that is not an HH:MM:SS time of day.
	ErrNotTime = errors.New("not an HH:MM:SS time")
)
