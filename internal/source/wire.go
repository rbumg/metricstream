package source

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/rbumg/metricstream/internal/aggregator"
)

// wireSample is the JSON representation of a metric sample on the wire. It is
// intentionally small and explicit so producers in any language can emit it.
type wireSample struct {
	Name      string            `json:"name"`
	Labels    map[string]string `json:"labels,omitempty"`
	Value     float64           `json:"value"`
	Timestamp time.Time         `json:"timestamp"`
}

// DecodeSample parses a JSON-encoded sample payload into an aggregator.Sample.
// It is exported so producers and tests can share the exact same codec.
func DecodeSample(data []byte) (aggregator.Sample, error) {
	var w wireSample
	if err := json.Unmarshal(data, &w); err != nil {
		return aggregator.Sample{}, fmt.Errorf("decode sample: %w", err)
	}
	if w.Name == "" {
		return aggregator.Sample{}, fmt.Errorf("decode sample: empty name")
	}
	if w.Timestamp.IsZero() {
		return aggregator.Sample{}, fmt.Errorf("decode sample: zero timestamp")
	}
	return aggregator.Sample{
		Name:      w.Name,
		Labels:    w.Labels,
		Value:     w.Value,
		Timestamp: w.Timestamp.UTC(),
	}, nil
}

// EncodeSample serialises a sample to its JSON wire form.
func EncodeSample(s aggregator.Sample) ([]byte, error) {
	return json.Marshal(wireSample{
		Name:      s.Name,
		Labels:    s.Labels,
		Value:     s.Value,
		Timestamp: s.Timestamp,
	})
}
