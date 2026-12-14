package core

import (
	"math/big"
	"testing"
)

// A negative decimal scale rounds the stored value to a power of ten:
// PostgreSQL NUMERIC(p,-s) holds whole multiples of 10^s.

func TestDecimalTextNegativeScale(t *testing.T) {
	tests := []struct {
		name  string
		n     int64
		scale int
		want  string
	}{
		{"positive", 12345, -2, "1234500"},
		{"negative", -12345, -2, "-1234500"},
		{"single digit", 7, -3, "7000"},
		{"zero", 0, -2, "0"},
		{"zero scale unchanged", 42, 0, "42"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := decimalText(big.NewInt(tt.n), tt.scale); got != tt.want {
				t.Errorf("decimalText(%d, %d) = %q, want %q", tt.n, tt.scale, got, tt.want)
			}
		})
	}
}

func TestCheckDecimalTextNegativeScale(t *testing.T) {
	tests := []struct {
		name      string
		s         string
		precision int
		scale     int
		wantErr   bool
	}{
		{"valid", "1234500", 5, -2, false},
		{"negative valid", "-1234500", 5, -2, false},
		{"zero", "0", 5, -2, false},
		{"fraction rejected", "12345.5", 5, -2, true},
		{"not a multiple of 100", "123450", 5, -2, true},
		{"exceeds precision", "12345678", 5, -2, true},
		{"at precision limit", "9999900", 5, -2, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := checkDecimalText(tt.s, tt.precision, tt.scale)
			if (err != nil) != tt.wantErr {
				t.Errorf("checkDecimalText(%q, %d, %d) error = %v, wantErr %v", tt.s, tt.precision, tt.scale, err, tt.wantErr)
			}
		})
	}
}

func TestCastToDecimalNegativeScale(t *testing.T) {
	tests := []struct {
		name      string
		v         any
		precision int
		scale     int
		want      string
		wantErr   bool
	}{
		{"int", 12345, 5, -2, "1234500", false},
		{"float rounds to hundred", 123456.7, 5, -2, "123500", false},
		{"string valid", "1234500", 5, -2, "1234500", false},
		{"string not a multiple", "12345", 5, -2, "", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := castToDecimal(tt.v, tt.precision, tt.scale)
			if (err != nil) != tt.wantErr {
				t.Errorf("castToDecimal(%v, %d, %d) error = %v, wantErr %v", tt.v, tt.precision, tt.scale, err, tt.wantErr)
				return
			}
			if tt.wantErr {
				return
			}
			if got != tt.want {
				t.Errorf("castToDecimal(%v, %d, %d) = %q, want %q", tt.v, tt.precision, tt.scale, got, tt.want)
			}
		})
	}
}

func TestNormalizeDecimalScale(t *testing.T) {
	tests := []struct {
		name      string
		precision int
		scale     int
		wantP     int
		wantS     int
	}{
		{"negative scale", 5, -2, 7, 0},
		{"positive scale unchanged", 10, 2, 10, 2},
		{"zero scale unchanged", 5, 0, 5, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, s := NormalizeDecimalScale(tt.precision, tt.scale)
			if p != tt.wantP || s != tt.wantS {
				t.Errorf("NormalizeDecimalScale(%d, %d) = (%d, %d), want (%d, %d)", tt.precision, tt.scale, p, s, tt.wantP, tt.wantS)
			}
		})
	}
}
