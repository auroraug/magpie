package otlp

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/yetone/magpie/internal/settings"
	"github.com/yetone/magpie/internal/usage"
)

func TestOTelProtobufExportTracesAndMetrics(t *testing.T) {
	type received struct {
		path, auth, ct string
		body           []byte
	}
	requests := make(chan received, 4)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		requests <- received{r.URL.Path, r.Header.Get("Authorization"), r.Header.Get("Content-Type"), b}
		w.Header().Set("Content-Type", "application/x-protobuf")
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	otelConfig(t, settings.OTel{Endpoint: collector.URL, Encoding: "protobuf", Metrics: true})
	stop := StartOTel()
	t.Cleanup(stop)

	now := time.Unix(1700000000, 123456789)
	r := Record{
		RouteID: 42, Time: now, Agent: "pi", Provider: "deepseek", Model: "deepseek-chat",
		Requested: "group/mine", Served: "deepseek-v4",
		Input: 10, CacheRead: 3, CacheWrite: 2, Output: 4, Reasoning: 1,
		Millis: 1200, TTFT: 200, Status: 200,
		ProviderKeyName: "PRIVATE-ACCOUNT", ProviderKeyID: "PRIVATE-KEY",
		CallerKeyName: "team-ci",
	}
	usage.Append(r)
	r.Status = 502
	usage.Append(r)
	stop()

	receive := func() received {
		select {
		case req := <-requests:
			return req
		case <-time.After(time.Second):
			t.Fatal("collector received no export")
			return received{}
		}
	}
	first, second := receive(), receive()
	if first.path != "/v1/traces" || second.path != "/v1/metrics" {
		t.Fatalf("paths: %s, %s", first.path, second.path)
	}
	if first.ct != "application/x-protobuf" || second.ct != "application/x-protobuf" {
		t.Fatalf("content-types: %q, %q", first.ct, second.ct)
	}
	if first.auth != "Bearer collector-test" {
		t.Fatalf("auth: %q", first.auth)
	}
	for _, req := range []received{first, second} {
		if len(req.body) == 0 {
			t.Fatalf("empty protobuf payload for %s", req.path)
		}
		if strings.Contains(string(req.body), "PRIVATE-") {
			t.Fatalf("private data leaked in protobuf payload for %s", req.path)
		}
	}

	// Verify ExportTraceServiceRequest -> ResourceSpans(1) -> ScopeSpans(2) -> Span(2)
	resSpans := pbFieldBytes(t, first.body, 1)
	if len(resSpans) != 1 {
		t.Fatalf("resourceSpans count = %d, want 1", len(resSpans))
	}
	scopeSpans := pbFieldBytes(t, resSpans[0], 2)
	if len(scopeSpans) != 1 {
		t.Fatalf("scopeSpans count = %d, want 1", len(scopeSpans))
	}
	spans := pbFieldBytes(t, scopeSpans[0], 2)
	if len(spans) != 2 {
		t.Fatalf("spans count = %d, want 2", len(spans))
	}
	// First span: 16-byte trace_id, 8-byte span_id, kind=3 (CLIENT), flags=1, status omitted (UNSET)
	if traceIDs := pbFieldBytes(t, spans[0], 1); len(traceIDs) != 1 || len(traceIDs[0]) != 16 {
		t.Fatalf("span[0] trace_id len = %v, want 16 bytes", traceIDs)
	}
	if spanIDs := pbFieldBytes(t, spans[0], 2); len(spanIDs) != 1 || len(spanIDs[0]) != 8 {
		t.Fatalf("span[0] span_id len = %v, want 8 bytes", spanIDs)
	}
	if kind := pbReadFirstVarint(spans[0], 6); kind != 3 {
		t.Fatalf("span[0] kind = %d, want 3", kind)
	}
	// Second span (502): Status(15) -> code(3) == 2 (ERROR)
	statuses := pbFieldBytes(t, spans[1], 15)
	if len(statuses) != 1 || pbReadFirstVarint(statuses[0], 3) != 2 {
		t.Fatalf("span[1] status = %x, want Status{code: 2}", statuses)
	}

	// Verify ExportMetricsServiceRequest -> ResourceMetrics(1) -> ScopeMetrics(2) -> Metric(2)
	resMetrics := pbFieldBytes(t, second.body, 1)
	if len(resMetrics) != 1 {
		t.Fatalf("resourceMetrics count = %d, want 1", len(resMetrics))
	}
	scopeMetrics := pbFieldBytes(t, resMetrics[0], 2)
	if len(scopeMetrics) != 1 {
		t.Fatalf("scopeMetrics count = %d, want 1", len(scopeMetrics))
	}
	metrics := pbFieldBytes(t, scopeMetrics[0], 2)
	if len(metrics) != 2 {
		t.Fatalf("metrics count = %d, want 2", len(metrics))
	}
	if !bytes.Contains(metrics[0], []byte("gen_ai.client.operation.duration")) {
		t.Fatalf("metric[0] missing name")
	}
	if !bytes.Contains(metrics[1], []byte("gen_ai.client.token.usage")) {
		t.Fatalf("metric[1] missing name")
	}
}

func TestOTelProtoSpanParentIDAndRejectedResponse(t *testing.T) {
	traceHex := "0102030405060708090a0b0c0d0e0f10"
	spanHex := "1112131415161718"
	parentHex := "2122232425262728"
	raw := pbEncodeSpan(otelWireSpan{
		TraceID:       traceHex,
		SpanID:        spanHex,
		ParentSpanID:  parentHex,
		Name:          "chat gpt-4o",
		Kind:          3,
		Flags:         1,
		StartUnixNano: 1000,
		EndUnixNano:   2000,
		Attributes:    []otelAttribute{otelString("gen_ai.request.model", "gpt-4o"), otelInt("gen_ai.usage.input_tokens", 123)},
		StatusCode:    2,
	})
	parents := pbFieldBytes(t, raw, 4)
	if len(parents) != 1 || hex.EncodeToString(parents[0]) != parentHex {
		t.Fatalf("parent_span_id = %x, want %s", parents, parentHex)
	}

	// Partial success response: field 1 (partial_success) -> field 1 (rejected_spans = 3)
	partial := pbAppendVarint(nil, 1, 3)
	resp := pbAppendBytes(nil, 1, partial)
	if got := otelProtoRejected(resp); got != 3 {
		t.Fatalf("otelProtoRejected = %d, want 3", got)
	}
	if got := otelProtoRejected(nil); got != 0 {
		t.Fatalf("otelProtoRejected(nil) = %d, want 0", got)
	}
}

func pbFieldBytes(t *testing.T, b []byte, wantField uint64) [][]byte {
	t.Helper()
	var out [][]byte
	for len(b) > 0 {
		tag, n := binary.Uvarint(b)
		if n <= 0 {
			t.Fatalf("invalid varint tag")
		}
		b = b[n:]
		fieldNum, wireType := tag>>3, tag&7
		if fieldNum == wantField && wireType == pbWireBytes {
			l, m := binary.Uvarint(b)
			if m <= 0 || l > uint64(len(b[m:])) {
				t.Fatalf("invalid bytes length for field %d", fieldNum)
			}
			out = append(out, b[m:m+int(l)])
			b = b[m+int(l):]
			continue
		}
		var ok bool
		b, ok = pbSkipField(b, wireType)
		if !ok {
			t.Fatalf("failed to skip field %d wireType %d", fieldNum, wireType)
		}
	}
	return out
}
