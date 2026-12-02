package otlp

import (
	"encoding/binary"
	"encoding/hex"
	"math"
	"strconv"
)

// Minimal zero-dependency OTLP/HTTP Protobuf wire encoder and partial-success
// response decoder. Field numbers follow opentelemetry-proto v1:
//   - common/v1/common.proto (KeyValue, AnyValue, InstrumentationScope)
//   - resource/v1/resource.proto (Resource)
//   - trace/v1/trace.proto (ResourceSpans, ScopeSpans, Span, Status)
//   - metrics/v1/metrics.proto (ResourceMetrics, ScopeMetrics, Metric, Histogram, HistogramDataPoint)
//   - collector/{trace,metrics}/v1/{trace,metrics}_service.proto

const (
	pbWireVarint  = 0
	pbWireFixed64 = 1
	pbWireBytes   = 2
	pbWireFixed32 = 5
)

func pbAppendTag(dst []byte, fieldNum uint64, wireType uint64) []byte {
	return binary.AppendUvarint(dst, (fieldNum<<3)|wireType)
}

func pbAppendVarint(dst []byte, fieldNum uint64, v uint64) []byte {
	dst = pbAppendTag(dst, fieldNum, pbWireVarint)
	return binary.AppendUvarint(dst, v)
}

func pbAppendFixed32(dst []byte, fieldNum uint64, v uint32) []byte {
	dst = pbAppendTag(dst, fieldNum, pbWireFixed32)
	return binary.LittleEndian.AppendUint32(dst, v)
}

func pbAppendFixed64(dst []byte, fieldNum uint64, v uint64) []byte {
	dst = pbAppendTag(dst, fieldNum, pbWireFixed64)
	return binary.LittleEndian.AppendUint64(dst, v)
}

func pbAppendDouble(dst []byte, fieldNum uint64, v float64) []byte {
	return pbAppendFixed64(dst, fieldNum, math.Float64bits(v))
}

func pbAppendBytes(dst []byte, fieldNum uint64, b []byte) []byte {
	dst = pbAppendTag(dst, fieldNum, pbWireBytes)
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func pbAppendString(dst []byte, fieldNum uint64, s string) []byte {
	dst = pbAppendTag(dst, fieldNum, pbWireBytes)
	dst = binary.AppendUvarint(dst, uint64(len(s)))
	return append(dst, s...)
}

func pbEncodeAnyValue(v map[string]any) []byte {
	var out []byte
	if s, ok := v["stringValue"].(string); ok {
		// AnyValue.string_value = 1 (always write even if empty so the oneof is set)
		return pbAppendString(out, 1, s)
	}
	if s, ok := v["intValue"].(string); ok {
		if n, err := strconv.ParseInt(s, 10, 64); err == nil {
			// AnyValue.int_value = 3
			return pbAppendVarint(out, 3, uint64(n))
		}
	}
	if n, ok := v["intValue"].(int64); ok {
		return pbAppendVarint(out, 3, uint64(n))
	}
	return out
}

func pbEncodeKeyValue(a otelAttribute) []byte {
	var out []byte
	if a.Key != "" {
		out = pbAppendString(out, 1, a.Key) // KeyValue.key = 1
	}
	if val := pbEncodeAnyValue(a.Value); len(val) > 0 {
		out = pbAppendBytes(out, 2, val) // KeyValue.value = 2
	}
	return out
}

func pbEncodeResource(attrs []otelAttribute) []byte {
	var out []byte
	for _, a := range attrs {
		out = pbAppendBytes(out, 1, pbEncodeKeyValue(a)) // Resource.attributes = 1
	}
	return out
}

func pbEncodeScope(name string) []byte {
	var out []byte
	if name != "" {
		out = pbAppendString(out, 1, name) // InstrumentationScope.name = 1
	}
	return out
}

func pbEncodeSpan(sp otelWireSpan) []byte {
	var out []byte
	if id, err := hex.DecodeString(sp.TraceID); err == nil && len(id) > 0 {
		out = pbAppendBytes(out, 1, id) // Span.trace_id = 1
	}
	if id, err := hex.DecodeString(sp.SpanID); err == nil && len(id) > 0 {
		out = pbAppendBytes(out, 2, id) // Span.span_id = 2
	}
	if sp.ParentSpanID != "" {
		if id, err := hex.DecodeString(sp.ParentSpanID); err == nil && len(id) > 0 {
			out = pbAppendBytes(out, 4, id) // Span.parent_span_id = 4
		}
	}
	if sp.Name != "" {
		out = pbAppendString(out, 5, sp.Name) // Span.name = 5
	}
	if sp.Kind != 0 {
		out = pbAppendVarint(out, 6, uint64(sp.Kind)) // Span.kind = 6
	}
	if sp.StartUnixNano != 0 {
		out = pbAppendFixed64(out, 7, sp.StartUnixNano) // Span.start_time_unix_nano = 7
	}
	if sp.EndUnixNano != 0 {
		out = pbAppendFixed64(out, 8, sp.EndUnixNano) // Span.end_time_unix_nano = 8
	}
	for _, a := range sp.Attributes {
		out = pbAppendBytes(out, 9, pbEncodeKeyValue(a)) // Span.attributes = 9
	}
	if sp.StatusCode != 0 {
		// Span.status = 15; Status.code = 3 (field 1 is deprecated_code)
		st := pbAppendVarint(nil, 3, uint64(sp.StatusCode))
		out = pbAppendBytes(out, 15, st)
	}
	if sp.Flags != 0 {
		out = pbAppendFixed32(out, 16, sp.Flags) // Span.flags = 16
	}
	return out
}

func (p otelTracesPayload) marshalProto() []byte {
	var scopeSpans []byte
	scopeSpans = pbAppendBytes(scopeSpans, 1, pbEncodeScope("github.com/yetone/magpie")) // ScopeSpans.scope = 1
	for _, sp := range p.spans {
		scopeSpans = pbAppendBytes(scopeSpans, 2, pbEncodeSpan(sp)) // ScopeSpans.spans = 2
	}
	var resSpans []byte
	if res := pbEncodeResource(p.resource); len(res) > 0 {
		resSpans = pbAppendBytes(resSpans, 1, res) // ResourceSpans.resource = 1
	}
	resSpans = pbAppendBytes(resSpans, 2, scopeSpans) // ResourceSpans.scope_spans = 2
	// ExportTraceServiceRequest.resource_spans = 1
	return pbAppendBytes(nil, 1, resSpans)
}

func pbEncodeHistogramDataPoint(h *otelHistogram) []byte {
	var out []byte
	if h.StartNano != 0 {
		out = pbAppendFixed64(out, 2, h.StartNano) // HistogramDataPoint.start_time_unix_nano = 2
	}
	if h.TimeNano != 0 {
		out = pbAppendFixed64(out, 3, h.TimeNano) // HistogramDataPoint.time_unix_nano = 3
	}
	if h.Count != 0 {
		out = pbAppendFixed64(out, 4, h.Count) // HistogramDataPoint.count = 4
	}
	// HistogramDataPoint.sum = 5 (proto3 optional double: always write when present)
	out = pbAppendDouble(out, 5, h.Sum)
	if len(h.Buckets) > 0 {
		// HistogramDataPoint.bucket_counts = 6 (packed repeated fixed64)
		packed := make([]byte, 0, len(h.Buckets)*8)
		for _, c := range h.Buckets {
			packed = binary.LittleEndian.AppendUint64(packed, c)
		}
		out = pbAppendBytes(out, 6, packed)
	}
	if len(h.Bounds) > 0 {
		// HistogramDataPoint.explicit_bounds = 7 (packed repeated double)
		packed := make([]byte, 0, len(h.Bounds)*8)
		for _, b := range h.Bounds {
			packed = binary.LittleEndian.AppendUint64(packed, math.Float64bits(b))
		}
		out = pbAppendBytes(out, 7, packed)
	}
	for _, a := range h.Attributes {
		out = pbAppendBytes(out, 9, pbEncodeKeyValue(a)) // HistogramDataPoint.attributes = 9
	}
	return out
}

func pbEncodeMetric(m otelWireMetric) []byte {
	var hist []byte
	for _, pt := range m.Points {
		hist = pbAppendBytes(hist, 1, pbEncodeHistogramDataPoint(pt)) // Histogram.data_points = 1
	}
	hist = pbAppendVarint(hist, 2, 1) // Histogram.aggregation_temporality = 2 (DELTA = 1)

	var out []byte
	if m.Name != "" {
		out = pbAppendString(out, 1, m.Name) // Metric.name = 1
	}
	if m.Unit != "" {
		out = pbAppendString(out, 3, m.Unit) // Metric.unit = 3
	}
	out = pbAppendBytes(out, 9, hist) // Metric.histogram = 9
	return out
}

func (p otelMetricsPayload) marshalProto() []byte {
	var scopeMetrics []byte
	scopeMetrics = pbAppendBytes(scopeMetrics, 1, pbEncodeScope("github.com/yetone/magpie")) // ScopeMetrics.scope = 1
	for _, m := range p.metrics {
		scopeMetrics = pbAppendBytes(scopeMetrics, 2, pbEncodeMetric(m)) // ScopeMetrics.metrics = 2
	}
	var resMetrics []byte
	if res := pbEncodeResource(p.resource); len(res) > 0 {
		resMetrics = pbAppendBytes(resMetrics, 1, res) // ResourceMetrics.resource = 1
	}
	resMetrics = pbAppendBytes(resMetrics, 2, scopeMetrics) // ResourceMetrics.scope_metrics = 2
	// ExportMetricsServiceRequest.resource_metrics = 1
	return pbAppendBytes(nil, 1, resMetrics)
}

// otelProtoRejected extracts partial_success.rejected_spans (traces) or
// partial_success.rejected_data_points (metrics) from an OTLP protobuf
// response. Both messages share field 1 (partial_success) -> field 1 (int64).
func otelProtoRejected(b []byte) int64 {
	var rejected int64
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			return rejected
		}
		b = b[n:]
		fieldNum, wireType := tag>>3, tag&7
		if fieldNum == 1 && wireType == pbWireBytes {
			l, m := binary.Uvarint(b)
			if m <= 0 || l > uint64(len(b[m:])) {
				return rejected
			}
			sub := b[m : m+int(l)]
			b = b[m+int(l):]
			if v := pbReadFirstVarint(sub, 1); v > 0 {
				rejected += v
			}
			continue
		}
		var ok bool
		b, ok = pbSkipField(b, wireType)
		if !ok {
			return rejected
		}
	}
	return rejected
}

func pbReadFirstVarint(b []byte, wantField uint64) int64 {
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			return 0
		}
		b = b[n:]
		fieldNum, wireType := tag>>3, tag&7
		if fieldNum == wantField && wireType == pbWireVarint {
			v, m := binary.Uvarint(b)
			if m <= 0 {
				return 0
			}
			return int64(v)
		}
		var ok bool
		b, ok = pbSkipField(b, wireType)
		if !ok {
			return 0
		}
	}
	return 0
}

func pbSkipField(b []byte, wireType uint64) ([]byte, bool) {
	switch wireType {
	case pbWireVarint:
		_, n := binary.Uvarint(b)
		if n <= 0 {
			return nil, false
		}
		return b[n:], true
	case pbWireFixed64:
		if len(b) < 8 {
			return nil, false
		}
		return b[8:], true
	case pbWireBytes:
		l, n := binary.Uvarint(b)
		if n <= 0 || l > uint64(len(b[n:])) {
			return nil, false
		}
		return b[n+int(l):], true
	case pbWireFixed32:
		if len(b) < 4 {
			return nil, false
		}
		return b[4:], true
	default:
		return nil, false
	}
}
