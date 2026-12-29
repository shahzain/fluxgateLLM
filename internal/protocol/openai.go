package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
)

// openAICodec implements Codec for OpenAI Chat Completions SSE.
type openAICodec struct {
	pendingQ
	clientWriter
	chunk oaChunk
}

type oaChunk struct {
	ID      string `json:"id"`
	Model   string `json:"model"`
	Choices []struct {
		Delta struct {
			Role      string          `json:"role"`
			Content   string          `json:"content"`
			ToolCalls json.RawMessage `json:"tool_calls"`
		} `json:"delta"`
		FinishReason *string `json:"finish_reason"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
	} `json:"usage"`
	Error *struct {
		Type    string          `json:"type"`
		Code    json.RawMessage `json:"code"`
		Message string          `json:"message"`
	} `json:"error"`
}

func (*openAICodec) Provider() string { return "openai" }

func (*openAICodec) Path(string) string { return "/v1/chat/completions" }

type oaRequest struct {
	Model         string          `json:"model,omitempty"`
	Messages      []Message       `json:"messages"`
	Tools         []oaTool        `json:"tools,omitempty"`
	MaxTokens     int             `json:"max_tokens,omitempty"`
	Temperature   *float64        `json:"temperature,omitempty"`
	Stream        bool            `json:"stream"`
	StreamOptions map[string]bool `json:"stream_options,omitempty"`
}

type oaTool struct {
	Type     string `json:"type"`
	Function Tool   `json:"function"`
}

func (*openAICodec) EncodeRequest(w io.Writer, req *ChatRequest) error {
	out := oaRequest{
		Model:       req.Model,
		MaxTokens:   req.MaxTokens,
		Temperature: req.Temperature,
		Stream:      true,
		StreamOptions: map[string]bool{
			"include_usage": true,
		},
	}
	if req.System != "" {
		out.Messages = append(out.Messages, Message{Role: "system", Content: req.System})
	}
	out.Messages = append(out.Messages, req.Messages...)
	if out.Messages == nil {
		out.Messages = []Message{}
	}
	for _, t := range req.Tools {
		out.Tools = append(out.Tools, oaTool{Type: "function", Function: t})
	}
	return json.NewEncoder(w).Encode(&out)
}

func (c *openAICodec) Decode(fr Frame, ev *CanonicalEvent) (bool, error) {
	c.pendingQ.reset()
	data := bytes.TrimSpace(fr.Data)
	if string(data) == "[DONE]" {
		c.push(CanonicalEvent{Kind: EventDone, Provider: "openai"})
		return c.pop(ev), nil
	}
	c.chunk = oaChunk{}
	if err := json.Unmarshal(data, &c.chunk); err != nil {
		return false, fmt.Errorf("%w: openai: %v", ErrMalformedFrame, err)
	}
	ch := &c.chunk
	base := CanonicalEvent{ID: ch.ID, Model: ch.Model, Provider: "openai"}

	if ch.Error != nil {
		e := base
		e.Kind = EventError
		e.ErrCode = string(bytes.Trim(ch.Error.Code, `"`))
		if e.ErrCode == "" || e.ErrCode == "null" {
			e.ErrCode = ch.Error.Type
		}
		e.ErrMessage = ch.Error.Message
		c.push(e)
		return c.pop(ev), nil
	}

	var finish string
	if len(ch.Choices) > 0 {
		d := &ch.Choices[0].Delta
		if d.Role != "" {
			e := base
			e.Kind, e.Role = EventRoleStart, d.Role
			c.push(e)
		}
		if d.Content != "" {
			e := base
			e.Kind, e.TextDelta = EventContentDelta, d.Content
			c.push(e)
		}
		if t := bytes.TrimSpace(d.ToolCalls); len(t) > 2 { // skip null / []
			e := base
			e.Kind, e.TextDelta = EventToolCallDelta, string(t)
			c.push(e)
		}
		if fr := ch.Choices[0].FinishReason; fr != nil {
			finish = *fr
		}
	}
	if finish != "" || ch.Usage != nil {
		e := base
		e.Kind, e.FinishReason = EventUsage, finish
		if ch.Usage != nil {
			e.PromptTokens, e.OutputTokens = ch.Usage.PromptTokens, ch.Usage.CompletionTokens
		}
		c.push(e)
	}
	return c.pop(ev), nil
}

func (c *openAICodec) Pending(ev *CanonicalEvent) bool { return c.pop(ev) }

func (c *openAICodec) EncodeClient(w io.Writer, ev *CanonicalEvent) error {
	return c.write(w, ev)
}
