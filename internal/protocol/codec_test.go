package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

// decodeStream scans raw SSE text and decodes every frame with codec,
// returning all canonical events (including queued ones).
func decodeStream(t *testing.T, c Codec, raw string) []CanonicalEvent {
	t.Helper()
	s := NewScanner(strings.NewReader(raw), 0)
	defer s.Close()
	var out []CanonicalEvent
	for {
		fr, err := s.Next()
		if err == io.EOF {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		var ev CanonicalEvent
		ok, err := c.Decode(fr, &ev)
		if err != nil {
			t.Fatalf("decode %q: %v", fr.Data, err)
		}
		for ok {
			out = append(out, ev)
			ev = CanonicalEvent{}
			ok = c.Pending(&ev)
		}
	}
}

func kinds(evs []CanonicalEvent) []StreamEventKind {
	k := make([]StreamEventKind, len(evs))
	for i, e := range evs {
		k[i] = e.Kind
	}
	return k
}

func text(evs []CanonicalEvent) string {
	var sb strings.Builder
	for _, e := range evs {
		if e.Kind == EventContentDelta {
			sb.WriteString(e.TextDelta)
		}
	}
	return sb.String()
}

const openAIStream = `data: {"id":"c1","model":"gpt-x","choices":[{"index":0,"delta":{"role":"assistant","content":""}}]}

: keep-alive

data: {"id":"c1","model":"gpt-x","choices":[{"index":0,"delta":{"content":"Hello"}}]}

data: {"id":"c1","model":"gpt-x","choices":[{"index":0,"delta":{"content":" wörld \"q\""}}]}

data: {"id":"c1","model":"gpt-x","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]}

data: {"id":"c1","model":"gpt-x","choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}

data: [DONE]

`

func TestOpenAIDecode(t *testing.T) {
	c, _ := NewCodec("openai")
	evs := decodeStream(t, c, openAIStream)
	want := []StreamEventKind{EventRoleStart, EventContentDelta, EventContentDelta, EventUsage, EventUsage, EventDone}
	if got := kinds(evs); !equalKinds(got, want) {
		t.Fatalf("kinds %v want %v", got, want)
	}
	if text(evs) != `Hello wörld "q"` {
		t.Fatalf("text %q", text(evs))
	}
	if evs[0].Role != "assistant" || evs[0].ID != "c1" || evs[0].Model != "gpt-x" || evs[0].Provider != "openai" {
		t.Fatalf("bad role start: %+v", evs[0])
	}
	if evs[3].FinishReason != "stop" {
		t.Fatalf("finish: %+v", evs[3])
	}
	if evs[4].PromptTokens != 7 || evs[4].OutputTokens != 3 {
		t.Fatalf("usage: %+v", evs[4])
	}
}

func TestOpenAIDecodeToolCallAndCombinedFrame(t *testing.T) {
	c, _ := NewCodec("openai")
	raw := `data: {"id":"c","model":"m","choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"f","arguments":""}}]}}]}

data: {"id":"c","model":"m","choices":[{"delta":{"content":"x"},"finish_reason":"length"}],"usage":{"prompt_tokens":1,"completion_tokens":2}}

`
	evs := decodeStream(t, c, raw)
	want := []StreamEventKind{EventToolCallDelta, EventContentDelta, EventUsage}
	if !equalKinds(kinds(evs), want) {
		t.Fatalf("kinds %v", kinds(evs))
	}
	if !json.Valid([]byte(evs[0].TextDelta)) || !strings.Contains(evs[0].TextDelta, "call_1") {
		t.Fatalf("tool delta: %q", evs[0].TextDelta)
	}
	if evs[2].FinishReason != "length" || evs[2].OutputTokens != 2 {
		t.Fatalf("usage: %+v", evs[2])
	}
}

func TestOpenAIDecodeError(t *testing.T) {
	c, _ := NewCodec("openai")
	evs := decodeStream(t, c, `data: {"error":{"code":"rate_limit","message":"slow down"}}`+"\n\n")
	if len(evs) != 1 || evs[0].Kind != EventError || evs[0].ErrCode != "rate_limit" || evs[0].ErrMessage != "slow down" {
		t.Fatalf("%+v", evs)
	}
}

func TestOpenAIMalformed(t *testing.T) {
	c, _ := NewCodec("openai")
	var ev CanonicalEvent
	ok, err := c.Decode(Frame{Data: []byte("{nope")}, &ev)
	if ok || !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
}

const anthropicStream = `event: message_start
data: {"type":"message_start","message":{"id":"msg_1","model":"claude-x","role":"assistant","usage":{"input_tokens":25,"output_tokens":1}}}

event: content_block_start
data: {"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}

event: ping
data: {"type":"ping"}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hello"}}

event: content_block_delta
data: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":" world"}}

event: content_block_stop
data: {"type":"content_block_stop","index":0}

event: message_delta
data: {"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":15}}

event: message_stop
data: {"type":"message_stop"}

`

func TestAnthropicDecode(t *testing.T) {
	c, _ := NewCodec("anthropic")
	evs := decodeStream(t, c, anthropicStream)
	want := []StreamEventKind{EventRoleStart, EventContentDelta, EventContentDelta, EventUsage, EventDone}
	if !equalKinds(kinds(evs), want) {
		t.Fatalf("kinds %v", kinds(evs))
	}
	if text(evs) != "Hello world" {
		t.Fatalf("text %q", text(evs))
	}
	if evs[0].ID != "msg_1" || evs[1].ID != "msg_1" || evs[1].Model != "claude-x" || evs[0].PromptTokens != 25 {
		t.Fatalf("state not propagated: %+v %+v", evs[0], evs[1])
	}
	u := evs[3]
	if u.FinishReason != "stop" || u.PromptTokens != 25 || u.OutputTokens != 15 {
		t.Fatalf("usage: %+v", u)
	}
}

func TestAnthropicStopReasonMapping(t *testing.T) {
	for in, want := range map[string]string{"end_turn": "stop", "stop_sequence": "stop", "max_tokens": "length", "tool_use": "tool_calls"} {
		if got := anthropicStopReason(in); got != want {
			t.Errorf("%s -> %s want %s", in, got, want)
		}
	}
}

func TestAnthropicToolUse(t *testing.T) {
	c, _ := NewCodec("anthropic")
	raw := `data: {"type":"message_start","message":{"id":"m","model":"x","usage":{"input_tokens":1}}}

data: {"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"tu_1","name":"get_weather"}}

data: {"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"city\":"}}

`
	evs := decodeStream(t, c, raw)
	if len(evs) != 3 || evs[1].Kind != EventToolCallDelta || evs[2].Kind != EventToolCallDelta {
		t.Fatalf("%v", kinds(evs))
	}
	for _, e := range evs[1:] {
		if !json.Valid([]byte(e.TextDelta)) {
			t.Fatalf("tool delta not valid JSON: %q", e.TextDelta)
		}
	}
	if !strings.Contains(evs[1].TextDelta, `"get_weather"`) || !strings.Contains(evs[2].TextDelta, `\"city\"`) {
		t.Fatalf("%q / %q", evs[1].TextDelta, evs[2].TextDelta)
	}
}

func TestAnthropicErrorEvent(t *testing.T) {
	c, _ := NewCodec("anthropic")
	evs := decodeStream(t, c, "event: error\ndata: {\"type\":\"error\",\"error\":{\"type\":\"overloaded_error\",\"message\":\"Overloaded\"}}\n\n")
	if len(evs) != 1 || evs[0].Kind != EventError || evs[0].ErrCode != "overloaded_error" {
		t.Fatalf("%+v", evs)
	}
}

func TestAnthropicEncodeRequest(t *testing.T) {
	c, _ := NewCodec("anthropic")
	var buf bytes.Buffer
	err := c.EncodeRequest(&buf, &ChatRequest{
		Model: "claude-x",
		Messages: []Message{
			{"system", "be brief"}, {"user", "hi"}, {"assistant", "hello"}, {"tool", "result"},
		},
		System: "base",
	})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Model     string `json:"model"`
		MaxTokens int    `json:"max_tokens"`
		System    string `json:"system"`
		Stream    bool   `json:"stream"`
		Messages  []Message
	}
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if got.System != "base\nbe brief" || got.MaxTokens != anthropicDefaultMaxTokens || !got.Stream || got.Model != "claude-x" {
		t.Fatalf("%+v", got)
	}
	if len(got.Messages) != 3 || got.Messages[2].Role != "user" || got.Messages[1].Role != "assistant" {
		t.Fatalf("messages: %+v", got.Messages)
	}
}

func TestOpenAIEncodeRequest(t *testing.T) {
	c, _ := NewCodec("openai")
	var buf bytes.Buffer
	if err := c.EncodeRequest(&buf, &ChatRequest{Model: "m", MaxTokens: 9, Messages: []Message{{"user", "hi"}},
		Tools: []Tool{{Name: "f", Parameters: json.RawMessage(`{"type":"object"}`)}}}); err != nil {
		t.Fatal(err)
	}
	s := buf.String()
	for _, want := range []string{`"stream":true`, `"include_usage":true`, `"max_tokens":9`, `"type":"function"`, `"name":"f"`} {
		if !strings.Contains(s, want) {
			t.Errorf("missing %s in %s", want, s)
		}
	}
}

const geminiStream = `data: {"candidates":[{"content":{"role":"model","parts":[{"text":"Hello"}]}}],"usageMetadata":{"promptTokenCount":4},"modelVersion":"gem-x","responseId":"r1"}

data: {"candidates":[{"content":{"role":"model","parts":[{"text":" there"}]},"finishReason":"STOP"}],"usageMetadata":{"promptTokenCount":4,"candidatesTokenCount":6},"modelVersion":"gem-x","responseId":"r1"}

`

func TestGeminiDecode(t *testing.T) {
	c, _ := NewCodec("gemini")
	evs := decodeStream(t, c, geminiStream)
	want := []StreamEventKind{EventContentDelta, EventContentDelta, EventUsage, EventDone}
	if !equalKinds(kinds(evs), want) {
		t.Fatalf("kinds %v", kinds(evs))
	}
	if text(evs) != "Hello there" || evs[0].ID != "r1" || evs[0].Model != "gem-x" {
		t.Fatalf("%+v", evs)
	}
	if evs[2].FinishReason != "stop" || evs[2].PromptTokens != 4 || evs[2].OutputTokens != 6 {
		t.Fatalf("usage %+v", evs[2])
	}
}

func TestGeminiEncodeRequestAndPath(t *testing.T) {
	c, _ := NewCodec("gemini")
	if p := c.Path("gemini-2.0-flash"); p != "/v1beta/models/gemini-2.0-flash:streamGenerateContent?alt=sse" {
		t.Fatalf("path %s", p)
	}
	var buf bytes.Buffer
	temp := 0.5
	if err := c.EncodeRequest(&buf, &ChatRequest{MaxTokens: 33, Temperature: &temp,
		Messages: []Message{{"system", "sys"}, {"user", "hi"}, {"assistant", "yo"}}}); err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	contents := got["contents"].([]any)
	if len(contents) != 2 || contents[1].(map[string]any)["role"] != "model" {
		t.Fatalf("contents %v", contents)
	}
	if got["generationConfig"].(map[string]any)["maxOutputTokens"].(float64) != 33 {
		t.Fatalf("gen config %v", got["generationConfig"])
	}
	if got["systemInstruction"] == nil {
		t.Fatal("systemInstruction missing")
	}
}

// Failover contract: the same text streamed from any upstream must produce
// identical OpenAI-shaped client content, and every client frame is valid JSON.
func TestCrossProviderClientContract(t *testing.T) {
	streams := map[string]string{"openai": openAIStream, "anthropic": anthropicStream, "gemini": geminiStream}
	wantText := map[string]string{"openai": `Hello wörld "q"`, "anthropic": "Hello world", "gemini": "Hello there"}
	for provider, raw := range streams {
		t.Run(provider, func(t *testing.T) {
			c, _ := NewCodec(provider)
			var out bytes.Buffer
			for _, ev := range decodeStream(t, c, raw) {
				ev := ev
				if err := c.EncodeClient(&out, &ev); err != nil {
					t.Fatal(err)
				}
			}
			// Re-parse the client stream with the OpenAI codec: lossless round trip.
			oc, _ := NewCodec("openai")
			back := decodeStream(t, oc, out.String())
			if text(back) != wantText[provider] {
				t.Fatalf("round trip text %q want %q", text(back), wantText[provider])
			}
			if !strings.HasSuffix(out.String(), "data: [DONE]\n\n") {
				t.Fatalf("missing [DONE]: %q", out.String())
			}
			sc := NewScanner(&out, 0)
			defer sc.Close()
			for {
				fr, err := sc.Next()
				if err != nil {
					break
				}
				if string(fr.Data) != "[DONE]" && !json.Valid(fr.Data) {
					t.Fatalf("invalid client JSON: %q", fr.Data)
				}
			}
		})
	}
}

func TestEncodeClientEscapes(t *testing.T) {
	ev := CanonicalEvent{Kind: EventContentDelta, TextDelta: "a\"b\\c\n\t\x01\xff</>", Model: "m"}
	b := AppendClientFrame(nil, &ev)
	var chunk struct {
		Choices []struct {
			Delta struct{ Content string }
		}
	}
	payload := bytes.TrimPrefix(bytes.TrimSpace(b), []byte("data: "))
	if err := json.Unmarshal(payload, &chunk); err != nil {
		t.Fatalf("invalid JSON %q: %v", payload, err)
	}
	if got := chunk.Choices[0].Delta.Content; got != "a\"b\\c\n\t\x01�</>" {
		t.Fatalf("got %q", got)
	}
}

func TestEncodeClientErrorAndNothing(t *testing.T) {
	b := AppendClientFrame(nil, &CanonicalEvent{Kind: EventError, ErrCode: "slow_consumer_evicted", ErrMessage: "bye"})
	if string(b) != `data: {"error":{"code":"slow_consumer_evicted","message":"bye"}}`+"\n\n" {
		t.Fatalf("%s", b)
	}
	if b := AppendClientFrame(nil, &CanonicalEvent{Kind: EventUsage}); len(b) != 0 {
		t.Fatalf("empty usage should emit nothing: %q", b)
	}
}

func TestParseChatRequestIngress(t *testing.T) {
	body := `{"model":"m","stream":true,"max_tokens":50,
	  "messages":[{"role":"user","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]},{"role":"assistant","content":null}],
	  "tools":[{"type":"function","function":{"name":"f","description":"d","parameters":{"type":"object"}}},{"name":"g"}]}`
	var req ChatRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatal(err)
	}
	if req.Messages[0].Content != "ab" || req.Messages[1].Content != "" || req.MaxTokens != 50 || !req.Stream {
		t.Fatalf("%+v", req)
	}
	if req.Tools[0].Name != "f" || req.Tools[0].Description != "d" || req.Tools[1].Name != "g" {
		t.Fatalf("tools %+v", req.Tools)
	}
}

func TestNewCodecUnknown(t *testing.T) {
	if _, err := NewCodec("nope"); err == nil {
		t.Fatal("expected error")
	}
	if EventDone.String() != "done" || StreamEventKind(99).String() == "" {
		t.Fatal("String()")
	}
}

func equalKinds(a, b []StreamEventKind) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
