package protocol

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/url"
	"strings"
)

// geminiCodec implements Codec for streamGenerateContent?alt=sse.
type geminiCodec struct {
	pendingQ
	clientWriter
	resp gmResponse
}

type gmPart struct {
	Text string `json:"text"`
}

type gmContent struct {
	Role  string   `json:"role,omitempty"`
	Parts []gmPart `json:"parts"`
}

type gmResponse struct {
	Candidates []struct {
		Content      gmContent `json:"content"`
		FinishReason string    `json:"finishReason"`
	} `json:"candidates"`
	UsageMetadata *struct {
		PromptTokenCount     int `json:"promptTokenCount"`
		CandidatesTokenCount int `json:"candidatesTokenCount"`
	} `json:"usageMetadata"`
	ModelVersion string `json:"modelVersion"`
	ResponseID   string `json:"responseId"`
	Error        *struct {
		Code    int    `json:"code"`
		Status  string `json:"status"`
		Message string `json:"message"`
	} `json:"error"`
}

func (*geminiCodec) Provider() string { return "gemini" }

func (*geminiCodec) Path(model string) string {
	return "/v1beta/models/" + url.PathEscape(model) + ":streamGenerateContent?alt=sse"
}

type gmRequest struct {
	Contents          []gmContent `json:"contents"`
	SystemInstruction *gmContent  `json:"systemInstruction,omitempty"`
	GenerationConfig  *struct {
		MaxOutputTokens int      `json:"maxOutputTokens,omitempty"`
		Temperature     *float64 `json:"temperature,omitempty"`
	} `json:"generationConfig,omitempty"`
}

func (*geminiCodec) EncodeRequest(w io.Writer, req *ChatRequest) error {
	out := gmRequest{Contents: []gmContent{}}
	var sys []string
	if req.System != "" {
		sys = append(sys, req.System)
	}
	for _, m := range req.Messages {
		switch m.Role {
		case "system", "developer":
			sys = append(sys, m.Content)
		case "assistant":
			out.Contents = append(out.Contents, gmContent{Role: "model", Parts: []gmPart{{m.Content}}})
		default:
			out.Contents = append(out.Contents, gmContent{Role: "user", Parts: []gmPart{{m.Content}}})
		}
	}
	if len(sys) > 0 {
		out.SystemInstruction = &gmContent{Parts: []gmPart{{strings.Join(sys, "\n")}}}
	}
	if req.MaxTokens > 0 || req.Temperature != nil {
		out.GenerationConfig = &struct {
			MaxOutputTokens int      `json:"maxOutputTokens,omitempty"`
			Temperature     *float64 `json:"temperature,omitempty"`
		}{req.MaxTokens, req.Temperature}
	}
	return json.NewEncoder(w).Encode(&out)
}

func geminiFinishReason(s string) string {
	switch s {
	case "STOP":
		return FinishStop
	case "MAX_TOKENS":
		return FinishLength
	}
	return strings.ToLower(s)
}

func (c *geminiCodec) Decode(fr Frame, ev *CanonicalEvent) (bool, error) {
	c.pendingQ.reset()
	c.resp = gmResponse{}
	if err := json.Unmarshal(bytes.TrimSpace(fr.Data), &c.resp); err != nil {
		return false, fmt.Errorf("%w: gemini: %v", ErrMalformedFrame, err)
	}
	r := &c.resp
	base := CanonicalEvent{ID: r.ResponseID, Model: r.ModelVersion, Provider: "gemini"}
	if r.Error != nil {
		e := base
		e.Kind, e.ErrCode, e.ErrMessage = EventError, r.Error.Status, r.Error.Message
		c.push(e)
		return c.pop(ev), nil
	}
	var finish string
	if len(r.Candidates) > 0 {
		cand := &r.Candidates[0]
		for _, p := range cand.Content.Parts {
			if p.Text != "" {
				e := base
				e.Kind, e.TextDelta = EventContentDelta, p.Text
				c.push(e)
			}
		}
		finish = geminiFinishReason(cand.FinishReason)
	}
	// Gemini repeats cumulative usageMetadata on every chunk; only report it
	// once the candidate is finished so consumers see a single usage event.
	if finish != "" {
		e := base
		e.Kind, e.FinishReason = EventUsage, finish
		if r.UsageMetadata != nil {
			e.PromptTokens = r.UsageMetadata.PromptTokenCount
			e.OutputTokens = r.UsageMetadata.CandidatesTokenCount
		}
		c.push(e)
		d := base
		d.Kind = EventDone
		c.push(d)
	}
	return c.pop(ev), nil
}

func (c *geminiCodec) Pending(ev *CanonicalEvent) bool { return c.pop(ev) }

func (c *geminiCodec) EncodeClient(w io.Writer, ev *CanonicalEvent) error {
	return c.write(w, ev)
}
