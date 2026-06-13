package source

import (
	"testing"
	"time"

	"github.com/rbumg/metricstream/internal/aggregator"
)

func TestSampleRoundTrip(t *testing.T) {
	in := aggregator.Sample{
		Name:      "http.request.duration",
		Labels:    map[string]string{"method": "GET", "status": "200"},
		Value:     12.5,
		Timestamp: time.Date(2026, 6, 13, 12, 0, 0, 0, time.UTC),
	}

	data, err := EncodeSample(in)
	if err != nil {
		t.Fatal(err)
	}
	out, err := DecodeSample(data)
	if err != nil {
		t.Fatal(err)
	}
	if out.Name != in.Name || out.Value != in.Value || !out.Timestamp.Equal(in.Timestamp) {
		t.Fatalf("round trip mismatch: %+v vs %+v", in, out)
	}
	if len(out.Labels) != len(in.Labels) || out.Labels["method"] != "GET" {
		t.Fatalf("labels mismatch: %+v", out.Labels)
	}
}

func TestDecodeRejectsInvalid(t *testing.T) {
	cases := map[string]string{
		"empty name":     `{"value":1,"timestamp":"2026-06-13T12:00:00Z"}`,
		"zero timestamp": `{"name":"m","value":1}`,
		"malformed json": `{not json`,
	}
	for name, payload := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := DecodeSample([]byte(payload)); err == nil {
				t.Fatalf("expected error for %s", name)
			}
		})
	}
}

func TestMemorySourceDeliversAndEOF(t *testing.T) {
	src := NewMemory(4)
	ctx := t.Context()

	want := aggregator.Sample{Name: "m", Value: 1, Timestamp: time.Now().UTC()}
	if !src.Offer(ctx, want) {
		t.Fatal("offer failed")
	}
	got, ack, err := src.Receive(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.Name != "m" {
		t.Fatalf("got %+v", got)
	}
	if err := ack(); err != nil {
		t.Fatalf("ack: %v", err)
	}

	src.CloseInput()
	if _, _, err := src.Receive(ctx); err == nil {
		t.Fatal("expected EOF after CloseInput")
	}
}
