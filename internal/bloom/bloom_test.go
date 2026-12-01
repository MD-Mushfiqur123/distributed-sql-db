package bloom

import (
	"fmt"
	"testing"
)

func TestNoFalseNegatives(t *testing.T) {
	f := New(10000, 0.01)
	for i := 0; i < 10000; i++ {
		f.Add([]byte(fmt.Sprintf("key-%d", i)))
	}
	for i := 0; i < 10000; i++ {
		if !f.MayContain([]byte(fmt.Sprintf("key-%d", i))) {
			t.Fatalf("false negative for key-%d", i)
		}
	}
}

func TestFalsePositiveRate(t *testing.T) {
	const n = 10000
	f := New(n, 0.01)
	for i := 0; i < n; i++ {
		f.Add([]byte(fmt.Sprintf("key-%d", i)))
	}
	fp := 0
	trials := 50000
	for i := 0; i < trials; i++ {
		if f.MayContain([]byte(fmt.Sprintf("absent-%d", i))) {
			fp++
		}
	}
	rate := float64(fp) / float64(trials)
	if rate > 0.02 {
		t.Fatalf("false positive rate %.4f exceeds 2x target 0.01", rate)
	}
	t.Logf("measured FPR %.4f (target 0.01), %d bytes", rate, len(f.Encode()))
}

func TestEncodeDecodeRoundTrip(t *testing.T) {
	f := New(1000, 0.01)
	for i := 0; i < 1000; i++ {
		f.Add([]byte(fmt.Sprintf("k%d", i)))
	}
	g, err := Decode(f.Encode())
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		if !g.MayContain([]byte(fmt.Sprintf("k%d", i))) {
			t.Fatalf("false negative after round trip: k%d", i)
		}
	}
	if !g.MayContain([]byte("k5")) {
		t.Fatal("known-added key must hit after round trip")
	}
}

func TestDecodeShort(t *testing.T) {
	if _, err := Decode([]byte{1, 2}); err == nil {
		t.Fatal("expected error on short input")
	}
}
