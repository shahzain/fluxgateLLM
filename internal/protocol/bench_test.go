package protocol

import (
	"bytes"
	"fmt"
	"io"
	"testing"
)

const benchEvents = 10_000

func openAIBenchStream(sep string) []byte {
	var b bytes.Buffer
	for i := 0; i < benchEvents; i++ {
		fmt.Fprintf(&b, `data: {"id":"chatcmpl-1","model":"gpt-x","choices":[{"index":0,"delta":{"content":"tok%d "}}]}%s%s`, i, sep, sep)
		if i%50 == 0 {
			fmt.Fprintf(&b, ": keep-alive%s%s", sep, sep)
		}
	}
	b.WriteString("data: [DONE]" + sep + sep)
	return b.Bytes()
}

func benchScanner(b *testing.B, stream []byte) {
	b.ReportAllocs()
	b.SetBytes(int64(len(stream)))
	r := bytes.NewReader(stream)
	for i := 0; i < b.N; i++ {
		r.Reset(stream)
		s := NewScanner(r, 0)
		n := 0
		for {
			_, err := s.Next()
			if err == io.EOF {
				break
			}
			if err != nil {
				b.Fatal(err)
			}
			n++
		}
		s.Close()
		if n != benchEvents+1 {
			b.Fatalf("events = %d", n)
		}
	}
	b.ReportMetric(float64(benchEvents+1), "events/op")
}

func BenchmarkSSEScanner(b *testing.B)     { benchScanner(b, openAIBenchStream("\n")) }
func BenchmarkSSEScannerCRLF(b *testing.B) { benchScanner(b, openAIBenchStream("\r\n")) }

func BenchmarkOpenAIDecode(b *testing.B) {
	frame := Frame{Data: []byte(`{"id":"chatcmpl-1","model":"gpt-x","choices":[{"index":0,"delta":{"content":"hello "}}]}`)}
	c, _ := NewCodec("openai")
	var ev CanonicalEvent
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if ok, err := c.Decode(frame, &ev); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkAnthropicDecode(b *testing.B) {
	frame := Frame{Event: []byte("content_block_delta"),
		Data: []byte(`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hello "}}`)}
	c, _ := NewCodec("anthropic")
	var ev CanonicalEvent
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if ok, err := c.Decode(frame, &ev); !ok || err != nil {
			b.Fatal(ok, err)
		}
	}
}

func BenchmarkEncodeClient(b *testing.B) {
	ev := CanonicalEvent{Kind: EventContentDelta, ID: "chatcmpl-1", Model: "gpt-x", TextDelta: "hello "}
	c, _ := NewCodec("openai")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if err := c.EncodeClient(io.Discard, &ev); err != nil {
			b.Fatal(err)
		}
	}
}
