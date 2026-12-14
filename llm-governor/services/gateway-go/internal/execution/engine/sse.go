package engine

import (
	"bytes"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/kungpaugasol/conflux/llm-governor/services/gateway-go/internal/providers/interfaces"
)

func (e *Engine) writeChunkEvent(w StreamWriter, buf *bytes.Buffer, chunk interfaces.Chunk, fallbackModel string) error {
	buf.Reset()
	buf.WriteString("data: ")
	appendChunkJSON(buf, chunk, fallbackModel)
	buf.WriteString("\n\n")
	if _, err := w.Write(buf.Bytes()); err != nil {
		return err
	}
	w.Flush()
	return nil
}

func (e *Engine) writeDone(w StreamWriter, buf *bytes.Buffer) error {
	buf.Reset()
	buf.WriteString("data: [DONE]\n\n")
	if _, err := w.Write(buf.Bytes()); err != nil {
		return err
	}
	w.Flush()
	return nil
}

func (e *Engine) writeStreamError(w StreamWriter, buf *bytes.Buffer, err error) {
	_, message, errType, code := statusEnvelope(err)
	buf.Reset()
	buf.WriteString(`data: {"error":{"message":`)
	writeJSONString(buf, message)
	buf.WriteString(`,"type":`)
	writeJSONString(buf, errType)
	buf.WriteString(`,"code":`)
	writeJSONString(buf, code)
	buf.WriteString("}}\n\n")
	if _, writeErr := w.Write(buf.Bytes()); writeErr == nil {
		w.Flush()
	}
}

func appendChunkJSON(buf *bytes.Buffer, chunk interfaces.Chunk, fallbackModel string) {
	id := chunk.ID
	if id == "" {
		id = "chatcmpl"
	}
	object := chunk.Object
	if object == "" {
		object = "chat.completion.chunk"
	}
	created := chunk.Created
	if created == 0 {
		created = time.Now().Unix()
	}
	model := chunk.Model
	if model == "" {
		model = fallbackModel
	}

	buf.WriteString(`{"id":`)
	writeJSONString(buf, id)
	buf.WriteString(`,"object":`)
	writeJSONString(buf, object)
	buf.WriteString(`,"created":`)
	writeInt(buf, created)
	buf.WriteString(`,"model":`)
	writeJSONString(buf, model)

	includeChoice := chunk.Usage == nil || chunk.Role != "" || chunk.Content != "" || chunk.FinishReason != ""
	if includeChoice {
		buf.WriteString(`,"choices":[{"index":0,"delta":{`)
		wroteField := false
		if chunk.Role != "" {
			buf.WriteString(`"role":`)
			writeJSONString(buf, chunk.Role)
			wroteField = true
		}
		if chunk.Content != "" {
			if wroteField {
				buf.WriteByte(',')
			}
			buf.WriteString(`"content":`)
			writeJSONString(buf, chunk.Content)
		}
		buf.WriteString(`},"finish_reason":`)
		writeJSONString(buf, chunk.FinishReason)
		buf.WriteString(`}]`)
	} else {
		buf.WriteString(`,"choices":[]`)
	}

	if chunk.Usage != nil {
		buf.WriteString(`,"usage":{"prompt_tokens":`)
		writeInt(buf, int64(chunk.Usage.PromptTokens))
		buf.WriteString(`,"completion_tokens":`)
		writeInt(buf, int64(chunk.Usage.CompletionTokens))
		buf.WriteString(`,"total_tokens":`)
		writeInt(buf, int64(chunk.Usage.TotalTokens))
		buf.WriteByte('}')
	}
	buf.WriteByte('}')
}

func writeInt(buf *bytes.Buffer, value int64) {
	var scratch [24]byte
	buf.Write(strconv.AppendInt(scratch[:0], value, 10))
}

func writeJSONString(buf *bytes.Buffer, s string) {
	const hexDigits = "0123456789abcdef"
	buf.WriteByte('"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			switch c {
			case '"':
				buf.WriteString(`\"`)
			case '\\':
				buf.WriteString(`\\`)
			case '\n':
				buf.WriteString(`\n`)
			case '\r':
				buf.WriteString(`\r`)
			case '\t':
				buf.WriteString(`\t`)
			case '\b':
				buf.WriteString(`\b`)
			case '\f':
				buf.WriteString(`\f`)
			default:
				if c < 0x20 {
					buf.WriteString(`\u00`)
					buf.WriteByte(hexDigits[c>>4])
					buf.WriteByte(hexDigits[c&0x0f])
				} else {
					buf.WriteByte(c)
				}
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			buf.WriteString(`\ufffd`)
			i++
			continue
		}
		buf.WriteString(s[i : i+size])
		i += size
	}
	buf.WriteByte('"')
}
