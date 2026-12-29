package protocol

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"testing"
	"testing/iotest"
)

type gotFrame struct{ event, data string }

func scanAll(t *testing.T, r io.Reader, max int) ([]gotFrame, error) {
	t.Helper()
	s := NewScanner(r, max)
	defer s.Close()
	var out []gotFrame
	for {
		fr, err := s.Next()
		if err != nil {
			if err == io.EOF {
				return out, nil
			}
			return out, err
		}
		out = append(out, gotFrame{string(fr.Event), string(fr.Data)})
	}
}

func TestScannerTable(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want []gotFrame
	}{
		{"lf", "data: a\n\ndata: b\n\n", []gotFrame{{"", "a"}, {"", "b"}}},
		{"crlf", "data: a\r\n\r\ndata: b\r\n\r\n", []gotFrame{{"", "a"}, {"", "b"}}},
		{"lone cr", "data: a\r\rdata: b\r\r", []gotFrame{{"", "a"}, {"", "b"}}},
		{"mixed endings", "data: a\n\ndata: b\r\n\r\ndata: c\r\r", []gotFrame{{"", "a"}, {"", "b"}, {"", "c"}}},
		{"event and data", "event: message_start\ndata: {\"x\":1}\n\n", []gotFrame{{"message_start", `{"x":1}`}}},
		{"no space after colon", "data:x\n\n", []gotFrame{{"", "x"}}},
		{"only one leading space stripped", "data:  x\n\n", []gotFrame{{"", " x"}}},
		{"multi-line data", "data: a\ndata: b\ndata: c\n\n", []gotFrame{{"", "a\nb\nc"}}},
		{"multi-line data crlf", "data: a\r\ndata: b\r\n\r\n", []gotFrame{{"", "a\nb"}}},
		{"keep-alive comment", ": keep-alive\n\ndata: a\n\n", []gotFrame{{"", "a"}}},
		{"ping comment inside event", "data: a\n: ping\ndata: b\n\n", []gotFrame{{"", "a\nb"}}},
		{"comment only crlf", ": ping\r\n\r\ndata: a\r\n\r\n", []gotFrame{{"", "a"}}},
		{"stray blank lines", "\n\n\ndata: a\n\n\n\ndata: b\n\n", []gotFrame{{"", "a"}, {"", "b"}}},
		{"id and retry ignored", "id: 7\nretry: 100\ndata: a\n\n", []gotFrame{{"", "a"}}},
		{"event without data skipped", "event: ping\n\ndata: a\n\n", []gotFrame{{"", "a"}}},
		{"empty data skipped", "data:\n\ndata: a\n\n", []gotFrame{{"", "a"}}},
		{"trailing event without blank line", "data: a\n\ndata: [DONE]", []gotFrame{{"", "a"}, {"", "[DONE]"}}},
		{"trailing event with single newline", "data: a\n", []gotFrame{{"", "a"}}},
		{"empty input", "", nil},
		{"data with colon", "data: {\"a\":\"b:c\"}\n\n", []gotFrame{{"", `{"a":"b:c"}`}}},
	}
	readers := map[string]func(io.Reader) io.Reader{
		"whole":    func(r io.Reader) io.Reader { return r },
		"onebyte":  iotest.OneByteReader,
		"dataerr":  iotest.DataErrReader,
		"halfread": iotest.HalfReader,
	}
	for _, tc := range tests {
		for rn, wrap := range readers {
			t.Run(tc.name+"/"+rn, func(t *testing.T) {
				got, err := scanAll(t, wrap(strings.NewReader(tc.in)), 0)
				if err != nil {
					t.Fatal(err)
				}
				if fmt.Sprint(got) != fmt.Sprint(tc.want) {
					t.Fatalf("got %q want %q", got, tc.want)
				}
			})
		}
	}
}

func TestScannerSplitMidTerminator(t *testing.T) {
	// CRLF terminator split exactly between \r and \n.
	r := io.MultiReader(strings.NewReader("data: a\r\n\r"), strings.NewReader("\ndata: b\r\n\r\n"))
	got, err := scanAll(t, r, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].data != "a" || got[1].data != "b" {
		t.Fatalf("got %q", got)
	}
}

func TestScannerLargeTool256KB(t *testing.T) {
	payload := strings.Repeat("x", 256<<10)
	in := "data: " + payload + "\n\ndata: tail\n\n"
	got, err := scanAll(t, strings.NewReader(in), 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].data != payload || got[1].data != "tail" {
		t.Fatalf("large frame mangled: %d frames", len(got))
	}
	// Also through a slow reader, forcing many compactions/growths.
	got, err = scanAll(t, iotest.HalfReader(strings.NewReader(in)), 0)
	if err != nil || len(got) != 2 || got[0].data != payload {
		t.Fatalf("half reader: err=%v frames=%d", err, len(got))
	}
}

func TestScannerFrameTooLarge(t *testing.T) {
	in := "data: " + strings.Repeat("y", 5000) + "\n\n"
	_, err := scanAll(t, strings.NewReader(in), 1024)
	if !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want ErrFrameTooLarge, got %v", err)
	}
	// Default cap: 1 MiB + 1 is rejected, error is sticky.
	s := NewScanner(strings.NewReader("data: "+strings.Repeat("z", DefaultMaxFrameBytes+10)+"\n\n"), 0)
	defer s.Close()
	if _, err := s.Next(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("want ErrFrameTooLarge, got %v", err)
	}
	if _, err := s.Next(); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatalf("error must be sticky, got %v", err)
	}
}

func TestScannerFrameAtCap(t *testing.T) {
	body := "data: " + strings.Repeat("a", 1000)
	got, err := scanAll(t, strings.NewReader(body+"\r\n\r\n"), len(body))
	if err != nil || len(got) != 1 {
		t.Fatalf("frame exactly at cap should pass: err=%v n=%d", err, len(got))
	}
}

func TestScannerReadErrorMidFrame(t *testing.T) {
	boom := errors.New("boom")
	r := io.MultiReader(strings.NewReader("data: a\n\ndata: partial"), iotest.ErrReader(boom))
	s := NewScanner(r, 0)
	defer s.Close()
	fr, err := s.Next()
	if err != nil || string(fr.Data) != "a" {
		t.Fatalf("first frame: %v %q", err, fr.Data)
	}
	if _, err := s.Next(); !errors.Is(err, boom) {
		t.Fatalf("want boom, got %v (truncated frame must not be returned)", err)
	}
}

func TestScannerCloseZeroesAndReuse(t *testing.T) {
	secret := "SECRET-PAYLOAD-THAT-MUST-NOT-LEAK"
	s := NewScanner(strings.NewReader("data: "+secret+"\n\n"), 0)
	if _, err := s.Next(); err != nil {
		t.Fatal(err)
	}
	buf := s.buf
	s.Close()
	s.Close() // idempotent
	if bytes.Contains(buf, []byte(secret)) {
		t.Fatal("buffer not zeroed on Close")
	}
	if _, err := s.Next(); err == nil {
		t.Fatal("Next after Close must fail")
	}
	// A fresh scanner (likely reusing the pooled buffer) must not see old bytes.
	s2 := NewScanner(strings.NewReader("data: new\n\n"), 0)
	defer s2.Close()
	fr, err := s2.Next()
	if err != nil || string(fr.Data) != "new" {
		t.Fatalf("got %q %v", fr.Data, err)
	}
	if bytes.Contains(s2.buf, []byte(secret)) {
		t.Fatal("reused buffer leaked prior content")
	}
}

func TestScannerCopiedStringsSurviveReuse(t *testing.T) {
	s := NewScanner(strings.NewReader("data: first\n\ndata: second\n\n"), 0)
	defer s.Close()
	fr, _ := s.Next()
	kept := string(fr.Data)
	if _, err := s.Next(); err != nil {
		t.Fatal(err)
	}
	if kept != "first" {
		t.Fatalf("copied string mutated: %q", kept)
	}
}

func TestScannerConcurrentPoolUse(t *testing.T) {
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			var in bytes.Buffer
			for i := 0; i < 200; i++ {
				fmt.Fprintf(&in, "data: g%d-%d\n\n", g, i)
			}
			s := NewScanner(&in, 0)
			defer s.Close()
			for i := 0; i < 200; i++ {
				fr, err := s.Next()
				if err != nil || string(fr.Data) != fmt.Sprintf("g%d-%d", g, i) {
					t.Errorf("g%d i%d: %q %v", g, i, fr.Data, err)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}

func TestScannerMalformedJSONDoesNotStopScanning(t *testing.T) {
	in := "data: {not json}\n\ndata: {\"id\":\"1\",\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n"
	s := NewScanner(strings.NewReader(in), 0)
	defer s.Close()
	c, _ := NewCodec("openai")
	var ev CanonicalEvent
	fr, _ := s.Next()
	if _, err := c.Decode(fr, &ev); !errors.Is(err, ErrMalformedFrame) {
		t.Fatalf("want ErrMalformedFrame, got %v", err)
	}
	fr, err := s.Next()
	if err != nil {
		t.Fatal(err)
	}
	ok, err := c.Decode(fr, &ev)
	if err != nil || !ok || ev.TextDelta != "ok" {
		t.Fatalf("scanner did not recover: ok=%v err=%v ev=%+v", ok, err, ev)
	}
}
