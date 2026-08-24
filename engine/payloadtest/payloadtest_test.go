package payloadtest

// A harness nobody has watched fail is decoration. These cases drive
// AssertFree through a recorder rather than a real *testing.T, so the suite
// can assert that it BITES — on a whole marker, on a truncated one, and on
// the vacuous case where the code under test raised no error at all.

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// recorder captures what AssertFree would have reported. Fatalf must not
// return, so it panics with a sentinel the caller recovers.
type recorder struct {
	testing.TB
	msgs []string
}

type fatal struct{}

func (r *recorder) Helper() {}

func (r *recorder) Errorf(format string, args ...any) {
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
}

func (r *recorder) Error(args ...any) {
	r.msgs = append(r.msgs, fmt.Sprint(args...))
}

func (r *recorder) Fatalf(format string, args ...any) {
	r.msgs = append(r.msgs, fmt.Sprintf(format, args...))
	panic(fatal{})
}

func (r *recorder) Fatal(args ...any) {
	r.msgs = append(r.msgs, fmt.Sprint(args...))
	panic(fatal{})
}

// run calls AssertFree and returns everything it reported.
func run(err error, payload ...string) (msgs []string) {
	r := &recorder{}
	defer func() {
		if p := recover(); p != nil {
			if _, ok := p.(fatal); !ok {
				panic(p)
			}
		}
		msgs = r.msgs
	}()
	AssertFree(r, err, payload...)
	return r.msgs
}

const marker = "4111111111111111"

func TestAssertFreeCatchesAWholeMarker(t *testing.T) {
	msgs := run(fmt.Errorf("not an int: %q", marker), marker)
	if len(msgs) == 0 {
		t.Fatal("a leaked marker was not reported")
	}
	if !strings.Contains(msgs[0], marker) {
		t.Errorf("the report does not show what leaked: %q", msgs[0])
	}
}

// The case that matters most: clipping a leaky error to a prefix is the
// obvious fix, and it is not one. The engine carried a clip() helper doing
// exactly this before ADR-0016 was swept.
func TestAssertFreeCatchesATruncatedMarker(t *testing.T) {
	clipped := marker[:12]
	if msgs := run(fmt.Errorf("not an int: %q…", clipped), marker); len(msgs) == 0 {
		t.Fatal("a truncated marker was accepted; clipping payload is still payload")
	}
}

func TestAssertFreeIgnoresARunShorterThanTheWindow(t *testing.T) {
	if msgs := run(fmt.Errorf("row %s", marker[:window-1]), marker); len(msgs) != 0 {
		t.Errorf("a %d-byte run was reported; ordinary prose would never pass: %v", window-1, msgs)
	}
}

func TestAssertFreePassesACleanError(t *testing.T) {
	if msgs := run(errors.New("csvf: row 3 column \"qty\": not an int"), marker); len(msgs) != 0 {
		t.Errorf("a clean error was reported as a leak: %v", msgs)
	}
}

// A nil error means the call under test accepted its input, so the assertion
// never ran. Reporting that as a pass is how a test comes to assert nothing.
func TestAssertFreeRefusesANilError(t *testing.T) {
	msgs := run(nil, marker)
	if len(msgs) == 0 {
		t.Fatal("a nil error was accepted, so a vacuous test would look green")
	}
}

func TestAssertFreeRefusesAShortMarker(t *testing.T) {
	if msgs := run(errors.New("some error"), "abc"); len(msgs) == 0 {
		t.Fatal("a 3-byte marker was accepted; it would collide with error prose")
	}
}

func TestAssertFreeRefusesNoMarkers(t *testing.T) {
	if msgs := run(errors.New("some error")); len(msgs) == 0 {
		t.Fatal("a call with no markers asserted nothing and said nothing")
	}
}
