package simulation

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"time"
)

const maxTraceBytes = 48 << 20

func nilStream(v interface{}) bool {
	if v == nil {
		return true
	}
	r := reflect.ValueOf(v)
	switch r.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan:
		return r.IsNil()
	}
	return false
}

// EncodeTrace serializes replay input, not transient Go pointers or RNG state.
// It never closes the supplied writer and bounds encoded output before writing.
func EncodeTrace(w io.Writer, t Trace) error {
	if nilStream(w) || t.Version != 1 || t.Config.validate() != nil || len(t.Actions) > t.Config.MaxActions {
		return ErrInvalidConfig
	}
	if t.Actions == nil {
		t.Actions = []Action{}
	}
	total := 0
	for _, a := range t.Actions {
		if len(a.Command) > t.Config.MaxCommandBytes || len(a.Artifact) > 32 || len(a.Kind) > 32 || a.ElectionTimeout < t.Config.ElectionMin || a.ElectionTimeout > t.Config.ElectionMax {
			return ErrInvalidAction
		}
		total += len(a.Command)
		if total > 32<<20 {
			return ErrLimit
		}
	}
	raw, err := json.Marshal(t)
	if err != nil {
		return err
	}
	if len(raw) > maxTraceBytes {
		return ErrLimit
	}
	for len(raw) != 0 {
		n, err := w.Write(raw)
		if n < 0 || n > len(raw) {
			return io.ErrShortWrite
		}
		raw = raw[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

// DecodeTrace rejects unknown fields, trailing values, oversized input and
// unbounded configurations before a replay allocates cluster state.
func DecodeTrace(r io.Reader) (Trace, error) {
	if nilStream(r) {
		return Trace{}, ErrInvalidConfig
	}
	raw, err := io.ReadAll(io.LimitReader(r, maxTraceBytes+1))
	if err != nil {
		return Trace{}, err
	}
	if len(raw) > maxTraceBytes {
		return Trace{}, ErrLimit
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	var t Trace
	opening, err := d.Token()
	if err != nil || opening != json.Delim('{') {
		return Trace{}, ErrInvalidConfig
	}
	seen := make(map[string]bool, 3)
	total := 0
	for d.More() {
		token, err := d.Token()
		if err != nil {
			return Trace{}, err
		}
		key, ok := token.(string)
		if !ok || seen[key] {
			return Trace{}, ErrInvalidConfig
		}
		seen[key] = true
		switch key {
		case "Version":
			if err = d.Decode(&t.Version); err != nil || t.Version != 1 {
				return Trace{}, ErrInvalidConfig
			}
		case "Config":
			if err = d.Decode(&t.Config); err != nil || t.Config.validate() != nil {
				return Trace{}, ErrInvalidConfig
			}
		case "Actions":
			if !seen["Config"] || !seen["Version"] {
				return Trace{}, ErrInvalidConfig
			}
			start, err := d.Token()
			if err != nil || start != json.Delim('[') {
				return Trace{}, ErrInvalidConfig
			}
			for d.More() {
				if len(t.Actions) >= t.Config.MaxActions {
					return Trace{}, ErrLimit
				}
				var a Action
				if err = d.Decode(&a); err != nil {
					return Trace{}, err
				}
				total += len(a.Command)
				if len(a.Command) > t.Config.MaxCommandBytes || total > 32<<20 || len(a.Kind) > 32 || len(a.Artifact) > 32 {
					return Trace{}, ErrLimit
				}
				if a.ElectionTimeout < t.Config.ElectionMin || a.ElectionTimeout > t.Config.ElectionMax {
					return Trace{}, ErrInvalidAction
				}
				t.Actions = append(t.Actions, a)
			}
			if end, err := d.Token(); err != nil || end != json.Delim(']') {
				return Trace{}, ErrInvalidConfig
			}
		default:
			return Trace{}, ErrInvalidConfig
		}
	}
	if end, err := d.Token(); err != nil || end != json.Delim('}') {
		return Trace{}, ErrInvalidConfig
	}
	var extra interface{}
	if err = d.Decode(&extra); err != io.EOF {
		return Trace{}, ErrInvalidConfig
	}
	if !seen["Actions"] || t.Version != 1 || t.Config.validate() != nil {
		return Trace{}, ErrInvalidConfig
	}
	return t, nil
}

// Minimize removes contiguous action blocks while preserving the original
// invariant class. Limit/availability/input errors never count as reproductions.
// Attempts and caller cancellation bound the reduction work. The result is
// locally reduced under this strategy, not a promised globally minimal trace.
func Minimize(ctx context.Context, t Trace, maxAttempts int) (Trace, error) {
	if ctx == nil || maxAttempts < 1 || maxAttempts > 10000 {
		return Trace{}, ErrInvalidConfig
	}
	_, err := Replay(ctx, t)
	var original *Failure
	if !errors.As(err, &original) {
		return Trace{}, ErrInvalidAction
	}
	if original.Invariant == "healed-progress" {
		// Removing service actions can invalidate the fairness premise. Retain
		// this complete replayable schedule rather than inventing a smaller
		// counterexample that simply never schedules the required work.
		out := Trace{Version: t.Version, Config: t.Config, Actions: make([]Action, len(t.Actions))}
		for i, a := range t.Actions {
			out.Actions[i] = cloneAction(a)
		}
		return out, nil
	}
	return reduceTrace(ctx, t, maxAttempts, func(candidate Trace) (bool, error) {
		_, err := Replay(ctx, candidate)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		var failure *Failure
		return errors.As(err, &failure) && failure.Invariant == original.Invariant, nil
	})
}

// MinimizeHistory preserves a definitive independent history violation. Raft
// invariant failures, checker timeouts and limit rejections are not substitutes.
func MinimizeHistory(ctx context.Context, t Trace, maxAttempts int, timeout time.Duration) (Trace, error) {
	if ctx == nil || maxAttempts < 1 || maxAttempts > 10000 || timeout <= 0 {
		return Trace{}, ErrInvalidConfig
	}
	report, err := Replay(ctx, t)
	if err != nil {
		return Trace{}, err
	}
	if err = CheckHistory(ctx, report, timeout); !errors.Is(err, ErrHistory) {
		if err != nil {
			return Trace{}, err
		}
		return Trace{}, ErrInvalidAction
	}
	return reduceTrace(ctx, t, maxAttempts, func(candidate Trace) (bool, error) {
		report, err := Replay(ctx, candidate)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		if err != nil {
			return false, nil
		}
		err = CheckHistory(ctx, report, timeout)
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
		return errors.Is(err, ErrHistory), nil
	})
}

func reduceTrace(ctx context.Context, t Trace, maxAttempts int, reproduces func(Trace) (bool, error)) (Trace, error) {
	best := Trace{Version: t.Version, Config: t.Config, Actions: append([]Action(nil), t.Actions...)}
	parts, attempts := 2, 0
	for len(best.Actions) > 0 && attempts < maxAttempts {
		if err := ctx.Err(); err != nil {
			return best, err
		}
		width := (len(best.Actions) + parts - 1) / parts
		reduced := false
		for start := 0; start < len(best.Actions) && attempts < maxAttempts; start += width {
			end := min(start+width, len(best.Actions))
			candidate := Trace{Version: best.Version, Config: best.Config}
			candidate.Actions = append(candidate.Actions, best.Actions[:start]...)
			candidate.Actions = append(candidate.Actions, best.Actions[end:]...)
			attempts++
			same, err := reproduces(candidate)
			if err != nil {
				return best, err
			}
			if same {
				best = candidate
				parts = max(2, parts-1)
				reduced = true
				break
			}
		}
		if reduced {
			continue
		}
		if parts >= len(best.Actions) {
			break
		}
		parts = min(len(best.Actions), parts*2)
	}
	for i := range best.Actions {
		best.Actions[i] = cloneAction(best.Actions[i])
	}
	return best, nil
}
