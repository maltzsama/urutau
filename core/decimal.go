package core

import (
	"fmt"
	"math"
	"math/big"
	"regexp"
	"strconv"
	"strings"
)

// castToDecimal renders an integral or float value as decimal text with the
// target precision and scale. Non-finite floats are rejected (NaN/±Inf have
// no decimal text). Every rendered value is checked against the declared
// precision — an overflow is an error, not silent truncation. A string
// passthrough (only reachable via the KindUnknown bypass) is validated the
// same way.
func castToDecimal(v any, precision, scale int) (any, error) {
	switch t := v.(type) {
	case nil:
		return nil, nil
	case int:
		return decimalChecked(big.NewInt(int64(t)), precision, scale)
	case int32:
		return decimalChecked(big.NewInt(int64(t)), precision, scale)
	case int64:
		return decimalChecked(big.NewInt(t), precision, scale)
	case float32:
		if err := checkFinite(float64(t)); err != nil {
			return nil, err
		}
		return floatTextChecked(float64(t), precision, scale)
	case float64:
		if err := checkFinite(t); err != nil {
			return nil, err
		}
		return floatTextChecked(t, precision, scale)
	case string:
		if err := checkDecimalText(t, precision, scale); err != nil {
			return nil, err
		}
		return t, nil
	}
	if u, ok := asUnsigned(v); ok {
		return decimalChecked(new(big.Int).SetUint64(u), precision, scale)
	}
	return nil, fmt.Errorf("core: cannot cast %T to decimal", v)
}

// checkFinite rejects NaN and ±Inf, which have no decimal text.
func checkFinite(f float64) error {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return fmt.Errorf("core: cannot cast non-finite float %v to decimal", f)
	}
	return nil
}

// decimalChecked renders an integral value and validates it against the
// declared precision/scale.
func decimalChecked(n *big.Int, precision, scale int) (string, error) {
	s := decimalText(n, scale)
	if err := checkDecimalText(s, precision, scale); err != nil {
		return "", err
	}
	return s, nil
}

// floatTextChecked renders a float value and validates it against the
// declared precision/scale.
func floatTextChecked(f float64, precision, scale int) (string, error) {
	s := decimalFloatText(f, scale)
	if err := checkDecimalText(s, precision, scale); err != nil {
		return "", err
	}
	return s, nil
}

// decimalTextRe matches a decimal literal: optional sign, integer digits,
// optional fraction.
var decimalTextRe = regexp.MustCompile(`^[+-]?\d+(?:\.\d+)?$`)

// checkDecimalText validates a decimal text against precision and scale: at
// most (precision - scale) integer digits and at most scale fraction digits.
// Non-numeric text and overflow are errors.
func checkDecimalText(s string, precision, scale int) error {
	if !decimalTextRe.MatchString(s) {
		return fmt.Errorf("core: %q is not a valid decimal text", s)
	}
	body := s
	if body[0] == '+' || body[0] == '-' {
		body = body[1:]
	}
	intPart := body
	fracPart := ""
	if i := strings.IndexByte(body, '.'); i >= 0 {
		intPart, fracPart = body[:i], body[i+1:]
	}
	if scale >= 0 {
		if len(fracPart) > scale {
			return fmt.Errorf("core: %q has %d fraction digits, decimal scale is %d", s, len(fracPart), scale)
		}
	} else {
		// A negative scale means the value is a whole multiple of 10^-scale:
		// no fraction, and the last -scale integer digits must be zero.
		if len(fracPart) > 0 {
			return fmt.Errorf("core: %q has fraction digits, decimal scale is %d", s, scale)
		}
		if !multipleOfPow10(intPart, -scale) {
			return fmt.Errorf("core: %q is not a multiple of 10^%d (scale %d)", s, -scale, scale)
		}
	}
	if len(intPart) > precision-scale {
		return fmt.Errorf("core: %q exceeds decimal precision %d (scale %d)", s, precision, scale)
	}
	return nil
}

// multipleOfPow10 reports whether n (a non-negative decimal integer with no
// sign or fraction) is a whole multiple of 10^z. Zero is a multiple of every
// power of ten.
func multipleOfPow10(n string, z int) bool {
	allZero := true
	for i := 0; i < len(n); i++ {
		if n[i] != '0' {
			allZero = false
			break
		}
	}
	if allZero {
		return true
	}
	if len(n) < z {
		return false
	}
	for i := len(n) - z; i < len(n); i++ {
		if n[i] != '0' {
			return false
		}
	}
	return true
}

func decimalText(n *big.Int, scale int) string {
	neg := n.Sign() < 0
	if neg {
		n = new(big.Int).Neg(n)
	}
	s := n.String()
	switch {
	case scale < 0:
		// A negative scale rounds the stored value to a power of ten: the
		// text is the unscaled digits followed by -scale trailing zeros.
		// Zero stays "0" (no trailing zeros).
		if s != "0" {
			s += strings.Repeat("0", -scale)
		}
	case scale > 0:
		for len(s) <= scale {
			s = "0" + s
		}
		intPart, frac := s[:len(s)-scale], s[len(s)-scale:]
		s = intPart + "." + frac
	}
	if neg {
		return "-" + s
	}
	return s
}

// decimalFloatText renders a float at the target scale. FormatFloat with an
// explicit scale rounds to that many fraction digits — the target's declared
// scale is authoritative, so this is the intended quantization, not silent
// truncation. The caller validates the rounded text against the precision
// afterwards, so an overflow is still an error.
func decimalFloatText(f float64, scale int) string {
	if scale < 0 {
		// A negative scale rounds to a power of ten. Quantize with exact
		// big.Rat arithmetic: float64 division/multiplication loses the exact
		// multiple for magnitudes near or above 2^53, which would then fail
		// checkDecimalText's multiple-of-10^-scale check.
		r := new(big.Rat).SetFloat64(f)
		pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-scale)), nil)
		q := new(big.Rat).Quo(r, new(big.Rat).SetInt(pow))
		return new(big.Int).Mul(roundRatToInt(q), pow).String()
	}
	return strconv.FormatFloat(f, 'f', scale, 64)
}

// roundRatToInt rounds q to the nearest integer, ties away from zero
// (matching math.Round's half-away-from-zero), with exact arithmetic.
func roundRatToInt(q *big.Rat) *big.Int {
	div := new(big.Int).Quo(q.Num(), q.Denom())
	rem := new(big.Int).Rem(q.Num(), q.Denom())
	twice := new(big.Int).Abs(rem)
	twice.Lsh(twice, 1) // 2*|rem|
	if twice.Cmp(q.Denom()) >= 0 {
		if q.Sign() >= 0 {
			div.Add(div, big.NewInt(1))
		} else {
			div.Sub(div, big.NewInt(1))
		}
	}
	return div
}

// NormalizeDecimalScale returns the scale-0 form of a decimal type when its
// scale is negative: NUMERIC(P, -S) stores values rounded to 10^S, so the
// same value written at scale 0 carries P+S digits. Sinks whose decimal type
// accepts only a non-negative scale (ClickHouse, Iceberg) map through this;
// the canonical value text is already the full, scaled value.
func NormalizeDecimalScale(precision, scale int) (int, int) {
	if scale < 0 {
		return precision - scale, 0
	}
	return precision, scale
}
