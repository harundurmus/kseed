package runner

import "testing"

func TestParseRate(t *testing.T) {
	cases := map[string]float64{"50/s": 50, "120/m": 2, "3600/h": 1}
	for in, wantPerSec := range cases {
		lim, err := parseRate(in)
		if err != nil {
			t.Fatalf("parseRate(%q) error: %v", in, err)
		}
		if lim == nil {
			t.Fatalf("parseRate(%q) returned nil limiter", in)
		}
		if float64(lim.Limit())-wantPerSec > 0.001 {
			t.Errorf("parseRate(%q) = %v/s, want %v/s", in, lim.Limit(), wantPerSec)
		}
	}
}

func TestParseRateEmptyReturnsNil(t *testing.T) {
	lim, err := parseRate("")
	if err != nil {
		t.Fatal(err)
	}
	if lim != nil {
		t.Error("empty rate should return nil limiter (unthrottled)")
	}
}

func TestParseRateInvalid(t *testing.T) {
	if _, err := parseRate("fast"); err == nil {
		t.Error("expected error for invalid rate")
	}
}
