package patterns

import (
	"net/netip"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	maxLine   = 8 << 10
	maxTokens = 96
)

type token struct {
	text    string
	capture bool
	dotted  bool
}

// Tokens retain complete values for paths, addresses and dotted identifiers.
// Punctuation used for key/value pairs and endpoint ports is structural.
func tokenize(line string, dst *[maxTokens]token) ([]token, bool) {
	return lex(line, dst, false)
}

func lex(line string, dst *[maxTokens]token, routePrefixes bool) ([]token, bool) {
	if len(line) > maxLine {
		return nil, false
	}
	line = message(line)
	n := 0
	write := func(s string, capture bool) bool {
		if n == len(dst) {
			return false
		}
		dst[n] = token{text: s, capture: capture, dotted: capture && dottedPair(s)}
		n++
		return true
	}
	for len(line) != 0 {
		r, width := utf8.DecodeRuneInString(line)
		if unicode.IsSpace(r) {
			line = line[width:]
			continue
		}
		if routePrefixes && r == '/' && n > 0 && isRequestMethod(dst[n-1].text) {
			if prefix, suffix, rest, ok := splitRequestTarget(line); ok {
				if !write(prefix, false) || !write(suffix, true) {
					return nil, false
				}
				line = rest
				continue
			}
		}
		if r < utf8.RuneSelf && punctuation(byte(r)) {
			if !write(line[:1], false) {
				return nil, false
			}
			line = line[1:]
			continue
		}
		i := width
		for i < len(line) {
			r, width := utf8.DecodeRuneInString(line[i:])
			if unicode.IsSpace(r) || r < utf8.RuneSelf && punctuation(byte(r)) {
				break
			}
			i += width
		}
		word := line[:i]
		line = line[i:]
		value := n > 0 && dst[n-1].text == "="
		// A named prefix on a generated identifier is part of the shape.
		if prefix, suffix, ok := strings.Cut(word, "_"); ok && letters(prefix) && suffix != "" && digit(suffix[0]) {
			if !write(word[:len(prefix)+1], false) {
				return nil, false
			}
			word = suffix
			value = true
		}
		// Paths are kept intact. In network endpoints the slash preceding
		// an address is a separator and the complete address is a field.
		if slash := strings.LastIndexByte(word, '/'); slash >= 0 && isIPv4(word[slash+1:]) {
			host := word[:slash]
			if host != "" && !write(host, true) {
				return nil, false
			}
			if !write(word[slash:slash+1], false) {
				return nil, false
			}
			word = word[slash+1:]
			value = true
		}
		if !write(word, value || variableWord(word)) {
			return nil, false
		}
	}
	return dst[:n], n > 0
}

func isRequestMethod(s string) bool {
	switch s {
	case "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH":
		return true
	default:
		return false
	}
}

// Keep the first named path segment and its trailing slash. Everything
// after it, including path and query punctuation, occupies one capture.
func splitRequestTarget(line string) (prefix, suffix, rest string, ok bool) {
	end := strings.IndexFunc(line, func(r rune) bool { return r == '"' || unicode.IsSpace(r) })
	if end < 0 {
		end = len(line)
	}
	segment, _, ok := strings.Cut(line[1:end], "/")
	if !ok || segment == "" || !letters(segment[:1]) {
		return "", "", line, false
	}
	for i := range len(segment) {
		if b := segment[i]; !letters(segment[i:i+1]) && b != '-' && b != '_' {
			return "", "", line, false
		}
	}
	split := len(segment) + 2
	return line[:split], line[split:end], line[end:], true
}

func punctuation(b byte) bool {
	return strings.IndexByte("=,:;[]()<>\"'{}!?&", b) >= 0
}

func variableWord(s string) bool {
	if s[0] == '/' || digit(s[0]) || (len(s) > 1 && (s[0] == '-' || s[0] == '+') && digit(s[1])) {
		return true
	}
	hasDigit, hasSeparator, isHex := false, false, len(s) >= 8
	for i := range len(s) {
		b := s[i]
		hasDigit = hasDigit || digit(b)
		hasSeparator = hasSeparator || strings.IndexByte("./_-@", b) >= 0
		isHex = isHex && (digit(b) || 'a' <= b|32 && b|32 <= 'f')
	}
	return isHex || hasDigit && hasSeparator
}

func isIPv4(s string) bool {
	if strings.Count(s, ".") != 3 {
		return false
	}
	ip, err := netip.ParseAddr(s)
	return err == nil && ip.Is4()
}

func dottedPair(s string) bool {
	left, right, ok := strings.Cut(s, ".")
	return ok && digits(left) && digits(right)
}

func digit(b byte) bool { return '0' <= b && b <= '9' }

func digits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if !digit(s[i]) {
			return false
		}
	}
	return true
}

func letters(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if b := s[i] | 32; b < 'a' || b > 'z' {
			return false
		}
	}
	return true
}

// Remove common transport envelopes before finding the message shape. An
// unrecognized header is learned along with its message. The raw line is
// always returned from storage.
func message(line string) string {
	var words [9]string
	var ends [9]int
	n, offset := 0, 0
	for n < len(words) && offset < len(line) {
		offset += len(line[offset:]) - len(strings.TrimLeft(line[offset:], " \t"))
		if offset == len(line) {
			break
		}
		end := strings.IndexAny(line[offset:], " \t")
		if end < 0 {
			end = len(line) - offset
		}
		words[n] = line[offset : offset+end]
		offset += end
		ends[n] = offset
		n++
	}
	// A label plus epoch, calendar date and repeated emitter identifier.
	if n == 9 && len(words[1]) >= 9 && digits(words[1]) && calendarDate(words[2]) &&
		words[3] == words[5] && level(words[8]) {
		return line[ends[8]:]
	}
	if n < 4 || !calendarDate(words[0]) || !clock(words[1]) {
		return line
	}
	i := 2
	if words[i] == "-" {
		i++
	}
	if !level(words[i]) {
		return line
	}
	rest := strings.TrimLeft(line[ends[i]:], " \t")
	if strings.HasPrefix(rest, "[") {
		if _, tail, ok := strings.Cut(rest, "] "); ok {
			rest = strings.TrimLeft(tail, " \t")
		}
	}
	if strings.HasPrefix(rest, "- ") {
		return rest[2:]
	}
	if header, body, ok := strings.Cut(rest, ": "); ok && strings.Contains(header, ".") && !strings.ContainsAny(header, " \t") {
		return body
	}
	return rest
}

func calendarDate(s string) bool {
	if len(s) == 10 && (s[4] == '-' || s[4] == '.') && s[7] == s[4] {
		return digits(s[:4]) && digits(s[5:7]) && digits(s[8:])
	}
	return len(s) == 8 && s[2] == '/' && s[5] == '/' && digits(s[:2]) && digits(s[3:5]) && digits(s[6:])
}

func clock(s string) bool {
	return len(s) >= 8 && s[2] == ':' && s[5] == ':' && digits(s[:2]) && digits(s[3:5]) && digits(s[6:8])
}

func level(s string) bool {
	switch s {
	case "TRACE", "DEBUG", "INFO", "WARN", "WARNING", "ERROR", "FATAL", "NOTICE", "CRITICAL":
		return true
	}
	return false
}
