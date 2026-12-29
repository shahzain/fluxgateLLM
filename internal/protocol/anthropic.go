package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// anthropicDefaultMaxTokens is used because /v1/messages requires max_tokens.
const anthropicDefaultMaxTokens = 512

// anthropicCodec implements Codec for the Anthropic Messages streaming API.
type anthropicCodec struct {
	pendingQ
	clientWriter
	ev anEvent

	id, model    string
	promptTokens int
	nTools       int // tool_use blocks seen so far; current tool index = nTools-1
}

type anEvent struct {
	Type    string `json:"type"`
	Message struct {
		ID    string `json:"id"`
		Model string `json:"model"`
		Usage struct {
			InputTokens  int `json:"input_tokens"`
			OutputTokens int `json:"output_tokens"`
		} `json:"usage"`
	} `json:"message"`
	ContentBlock struct {
		Type string `json:"type"`
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"content_block"`
	Delta struct {
		Type        string `json:"type"`
		Text        string `json:"text"`
		PartialJSON string `json:"partial_json"`
		StopReason  string `json:"stop_reason"`
	} `json:"delta"`
	Usage struct {
		InputTokens  int `json:"input_tokens"`
		OutputTokens int `json:"output_tokens"`
	} `json:"usage"`
	Error struct {
		Type    string `json:"type"`
		Message string `json:"message"`
	} `json:"error"`
}

func (*anthropicCodec) Provider() string { return "anthropic" }

func (*anthropicCodec) Path(string) string { return "/v1/messages" }

type anTool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type anRequest struct {
	Model       string    `json:"model,omitempty"`
	MaxTokens   int       `json:"max_tokens"`
	System      string    `json:"system,omitempty"`
	Messages    []Message `json:"messages"`
	Tools       []anTool  `json:"tools,omitempty"`
	Temperature *float64  `json:"temperature,omitempty"`
	Stream      bool      `json:"stream"`
}

func (*anthropicCodec) EncodeRequest(w io.Writer, req *ChatRequest) error {
	out := anRequest{
		Model:       req.Model,
		MaxTokens:   req.MaxTokens,
		Temperature: req.Temperature,
		Stream:      true,
		Messages:    []Message{},
	}
	if out.MaxTokens <= 0 {
		out.MaxTokens = anthropicDefaultMaxTokens
	}
	var sys []string
	if req.System != "" {
		sys = append(sys, req.System)
	}
	for _, m := range req.Messages {
		switch m.Role {
		case "system", "developer":
			sys = append(sys, m.Content)
		case "assistant":
			out.Messages = append(out.Messages, m)
		default: // user, tool, anything else is sent as a user turn
			out.Messages = append(out.Messages, Message{Role: "user", Content: m.Content})
		}
	}
	out.System = strings.Join(sys, "\n")
	for _, t := range req.Tools {
		schema := t.Parameters
		if len(schema) == 0 {
			schema = json.RawMessage(`{"type":"object"}`)
		}
		out.Tools = append(out.Tools, anTool{t.Name, t.Description, schema})
	}
	return json.NewEncoder(w).Encode(&out)
}

func anthropicStopReason(s string) string {
	switch s {
	case "end_turn", "stop_sequence":
		return FinishStop
	case "max_tokens":
		return FinishLength
	case "tool_use":
		return FinishToolCalls
	}
	return s
}

func (c *anthropicCodec) base() CanonicalEvent {
	return CanonicalEvent{ID: c.id, Model: c.model, Provider: "anthropic"}
}

func (c *anthropicCodec) Decode(fr Frame, ev *CanonicalEvent) (bool, error) {
	c.pendingQ.reset()
	c.ev = anEvent{}
	if err := json.Unmarshal(bytes.TrimSpace(fr.Data), &c.ev); err != nil {
		return false, fmt.Errorf("%w: anthropic: %v", ErrMalformedFrame, err)
	}
	a := &c.ev
	typ := a.Type
	if typ == "" {
		typ = string(fr.Event)
	}
	switch typ {
	case "message_start":
		c.id, c.model = a.Message.ID, a.Message.Model
		c.promptTokens = a.Message.Usage.InputTokens
		e := c.base()
		e.Kind, e.Role, e.PromptTokens = EventRoleStart, "assistant", c.promptTokens
		c.push(e)
	case "content_block_start":
		if a.ContentBlock.Type == "tool_use" {
			c.nTools++
			e := c.base()
			e.Kind = EventToolCallDelta
			e.TextDelta = `[{"index":` + strconv.Itoa(c.nTools-1) + `,"id":` + string(appendJSONString(nil, a.ContentBlock.ID)) +
				`,"type":"function","function":{"name":` + string(appendJSONString(nil, a.ContentBlock.Name)) + `,"arguments":""}}]`
			c.push(e)
		}
	case "content_block_delta":
		switch a.Delta.Type {
		case "text_delta":
			if a.Delta.Text != "" {
				e := c.base()
				e.Kind, e.TextDelta = EventContentDelta, a.Delta.Text
				c.push(e)
			}
		case "input_json_delta":
			e := c.base()
			e.Kind = EventToolCallDelta
			e.TextDelta = `[{"index":` + strconv.Itoa(max(c.nTools-1, 0)) + `,"function":{"arguments":` +
				string(appendJSONString(nil, a.Delta.PartialJSON)) + `}}]`
			c.push(e)
		}
	case "message_delta":
		e := c.base()
		e.Kind = EventUsage
		e.FinishReason = anthropicStopReason(a.Delta.StopReason)
		e.PromptTokens = c.promptTokens
		if a.Usage.InputTokens > 0 {
			e.PromptTokens = a.Usage.InputTokens
		}
		e.OutputTokens = a.Usage.OutputTokens
		c.push(e)
	case "message_stop":
		e := c.base()
		e.Kind = EventDone
		c.push(e)
	case "error":
		e := c.base()
		e.Kind, e.ErrCode, e.ErrMessage = EventError, a.Error.Type, a.Error.Message
		c.push(e)
	case "ping", "content_block_stop":
	}
	return c.pop(ev), nil
}

func (c *anthropicCodec) Pending(ev *CanonicalEvent) bool { return c.pop(ev) }

func (c *anthropicCodec) EncodeClient(w io.Writer, ev *CanonicalEvent) error {
	return c.write(w, ev)
}
