package core

import (
	"math/big"
	"testing"
)

// A negative scale rounds the stored value to a power of ten: NUMERIC(5,-2)
// holds values rounded to hundreds, so the text carries that many trailing
// zeros and no fraction.
func TestDecimalTextWithNegativeScale(t *testing.T) {
	negative, ok := new(big.Int).SetString("-12345", 10)
	if !ok {
		t.Fatal("bad literal")
	}
	if got, want := decimalText(negative, -2), "-1234500"; got != want {
		t.Fatalf("decimalText(-12345, -2) = %q, want %q", got, want)
	}
	if got, want := decimalText(big.NewInt(7), -3), "7000"; got != want {
		t.Fatalf("decimalText(7, -3) = %q, want %q", got, want)
	}
}

func TestCheckDecimalTextWithNegativeScale(t *testing.T) {
	if err := checkDecimalText("1234500", 5, -2); err != nil {
		t.Fatalf("checkDecimalText(1234500, 5, -2): %v", err)
	}
	if err := checkDecimalText("-1234500", 5, -2); err != nil {
		t.Fatalf("checkDecimalText(-1234500, 5, -2): %v", err)
	}
	if err := checkDecimalText("12345.5", 5, -2); err == nil {
		t.Fatal("a fractional value was accepted for a negative scale")
	}
	if err := checkDecimalText("12345678", 5, -2); err == nil {
		t.Fatal("a value wider than precision minus scale was accepted")
	}
}
