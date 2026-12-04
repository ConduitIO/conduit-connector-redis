// Copyright © 2026 Meroxa, Inc. & Gophers Lab Technologies Pvt. Ltd.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package destination

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"unicode/utf8"

	"github.com/conduitio-labs/conduit-connector-redis/codes"
)

const paramWriteNestedAsJSON = "stream.writeNestedAsJSON"

// payloadToStreamArgs turns a JSON object payload into XADD field/value
// arguments, in the payload's field order. Every value is written exactly as
// it appears in the payload:
//   - a string is written as the string;
//   - a number or a boolean is written as its JSON text (12345678901234567890,
//     1e3, true), never reformatted;
//   - an object, an array or null is written as its compact JSON text when
//     writeNestedAsJSON is set, and refused otherwise.
//
// A payload that is not valid UTF-8, has a field name twice, or a string
// escape that is not valid Unicode is refused: Go's JSON decoder would
// replace the bytes with U+FFFD or keep only the last field, silently.
func payloadToStreamArgs(payload []byte, writeNestedAsJSON bool) ([]interface{}, error) {
	// Invariant 6: never write a value other than the one in the record.
	// guard: dest-utf8 tests=TestDestinationValues_InvalidUTF8
	if !utf8.Valid(payload) {
		return nil, unsupported("the payload is not valid UTF-8")
	}
	// Invariant 6: Go's decoder turns a \u escape that is not valid Unicode (a
	// lone surrogate such as \ud800) into U+FFFD. Counting U+FFFD in the
	// output cannot tell that apart from a real one (`\\ufffd` is the text
	// backslash-u-f-f-f-d), so the raw string tokens are scanned instead, for
	// names and values alike.
	// guard: dest-invalid-escape tests=TestDestinationValues_InvalidEscape
	if off, err := findInvalidEscape(payload); err != nil {
		return nil, unsupported(fmt.Sprintf("the string at byte %d has a \\u escape that is not valid Unicode (%v)", off, err))
	}
	dec := json.NewDecoder(bytes.NewReader(payload))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid json received in payload: %w", err)
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return nil, fmt.Errorf("invalid json received in payload: expected an object, got %v", tok)
	}

	seen := make(map[string]bool)
	var args []interface{}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("invalid json received in payload: %w", err)
		}
		name, _ := tok.(string)
		// guard: dest-duplicate-field tests=TestDestinationValues_DuplicateField
		if seen[name] {
			return nil, unsupported(fmt.Sprintf("field %q appears more than once", name))
		}
		seen[name] = true

		var raw json.RawMessage
		if err := dec.Decode(&raw); err != nil {
			return nil, fmt.Errorf("invalid json received in payload: field %q: %w", name, err)
		}
		value, err := streamValue(name, raw, writeNestedAsJSON)
		if err != nil {
			return nil, err
		}
		args = append(args, name, value)
	}
	if _, err := dec.Token(); err != nil { // closing '}'
		return nil, fmt.Errorf("invalid json received in payload: %w", err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("invalid json received in payload: data after the object")
	}
	if len(args) == 0 {
		return nil, fmt.Errorf("no key-value pair received")
	}
	return args, nil
}

// streamValue returns the stream value for one field's raw JSON value.
func streamValue(name string, raw json.RawMessage, writeNestedAsJSON bool) (string, error) {
	switch raw[0] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return "", fmt.Errorf("invalid json received in payload: field %q: %w", name, err)
		}
		return s, nil
	case '{', '[', 'n':
		// guard: dest-nested tests=TestDestinationValues_NestedAndNull
		if !writeNestedAsJSON {
			return "", unsupported(fmt.Sprintf("field %q is an object, an array or null, which a stream value cannot hold", name))
		}
		var buf bytes.Buffer
		if err := json.Compact(&buf, raw); err != nil {
			return "", fmt.Errorf("invalid json received in payload: field %q: %w", name, err)
		}
		return buf.String(), nil
	default:
		// a number, true or false: its JSON text, as sent
		return string(raw), nil
	}
}

// findInvalidEscape scans the string tokens of a JSON text, tracking
// backslash escapes, and returns the byte offset and the reason of the first
// \u escape that is not valid Unicode: a low surrogate with no high surrogate
// before it, or a high surrogate not followed by a low surrogate escape.
func findInvalidEscape(b []byte) (int, error) {
	inString := false
	for i := 0; i < len(b); i++ {
		c := b[i]
		if !inString {
			inString = c == '"'
			continue
		}
		switch c {
		case '"':
			inString = false
		case '\\':
			if i+1 >= len(b) {
				return 0, nil // truncated: the JSON decoder reports it
			}
			if b[i+1] != 'u' {
				i++ // \\, \", \n ...: skip the escaped byte
				continue
			}
			r, ok := hex4(b, i+2)
			if !ok {
				return 0, nil // malformed: the JSON decoder reports it
			}
			i += 5
			switch {
			case r >= 0xDC00 && r <= 0xDFFF:
				return i - 5, fmt.Errorf("lone low surrogate \\u%04x", r)
			case r >= 0xD800 && r <= 0xDBFF:
				lo, ok := rune(0), false
				if i+2 < len(b) && b[i+1] == '\\' && b[i+2] == 'u' {
					lo, ok = hex4(b, i+3)
				}
				if !ok || lo < 0xDC00 || lo > 0xDFFF {
					return i - 5, fmt.Errorf("lone high surrogate \\u%04x", r)
				}
				i += 6
			}
		}
	}
	return 0, nil
}

func hex4(b []byte, at int) (rune, bool) {
	if at+4 > len(b) {
		return 0, false
	}
	v, err := strconv.ParseUint(string(b[at:at+4]), 16, 16)
	return rune(uint16(v)), err == nil
}

// noPayload is the refusal of a record that carries no payload to write (a
// delete): there is nothing to store, and writing nothing and acking would
// hide the delete. There is no opt-in.
func noPayload() error {
	return &codes.Error{
		Code: codes.ValueUnsupported,
		Msg:  "the record has no payload (a delete or an empty record), so there is nothing to write",
		Fix:  "drop delete records before the destination, for example with a filter processor",
	}
}

func unsupported(msg string) error {
	return &codes.Error{
		Code:  codes.ValueUnsupported,
		Param: paramWriteNestedAsJSON,
		Msg:   "cannot write the record to the stream without changing it: " + msg,
		Fix: "fix the producer or transform the record (for example with a processor) so every field is a string, " +
			"a number or a boolean; for objects, arrays and null, set stream.writeNestedAsJSON: true to store them as JSON text",
	}
}
