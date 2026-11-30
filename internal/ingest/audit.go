package ingest

import (
	"encoding/hex"
	"strconv"
	"strings"
	"unicode/utf8"
)

func projectAudit(line string) (OCSFEvent, bool) {
	// Auditd can append interpreted fields after an ASCII group separator.
	line, _, _ = strings.Cut(line, "\x1d")
	if strings.ContainsAny(line, "\r\n") {
		return OCSFEvent{}, false
	}
	if strings.HasPrefix(line, "node=") {
		_, line = auditToken(line)
		line = strings.TrimLeft(line, " \t")
	}
	kind, fields := auditToken(line)
	fields = strings.TrimLeft(fields, " \t")
	var event OCSFEvent
	switch kind {
	case "type=USER_CMD":
		event.ClassUID, event.ActivityID = ProcessActivity, LaunchProcess
	case "type=ADD_USER":
		event.ClassUID, event.ActivityID = AccountChange, CreateAccount
	case "type=DEL_USER":
		event.ClassUID, event.ActivityID = AccountChange, DeleteAccount
	default:
		return OCSFEvent{}, false
	}
	var values auditValues
	if fields == "" || !values.read(fields, event.ClassUID, false) {
		return OCSFEvent{}, false
	}
	if event.ClassUID == ProcessActivity {
		event.CommandLine = values.cmd.command()
		if event.CommandLine == "" {
			return OCSFEvent{}, false
		}
	} else {
		event.UserUID = auditUID(values.id.text)
		if values.acct.text != "?" {
			event.User = auditText(values.acct.text)
		}
	}
	event.ActorUID = auditUID(values.auid.text)
	event.SourceIP = NormalizeIP(values.addr.text)
	switch values.result.text {
	case "success":
		event.Status = Success
	case "failed", "failure":
		event.Status = Failure
	}
	return event, true
}

type auditValue struct {
	text string
	kind byte // zero if absent, '=' for a bare value, '"' for a quoted value
}

type auditValues struct {
	auid, addr, result, cmd, id, acct auditValue
}

// read scans key/value tokens in the record and its optional single-quoted
// msg payload. Text inside double quotes belongs entirely to its field.
func (a *auditValues) read(line string, classUID int, nested bool) bool {
	for {
		line = strings.TrimLeft(line, " \t")
		if line == "" {
			return true
		}
		i := strings.IndexAny(line, "= \t")
		if i <= 0 || line[i] != '=' || i+1 == len(line) {
			return false
		}
		key := line[:i]
		line = line[i+1:]
		var value auditValue
		switch line[0] {
		case '"':
			var closed bool
			value.text, line, closed = strings.Cut(line[1:], "\"")
			if !closed {
				return false
			}
			value.kind = '"'
		case '\'':
			// Auditd quotes the complete userspace payload. Its double-quoted
			// strings can themselves contain literal apostrophes.
			if key != "msg" || nested {
				return false
			}
			end := strings.LastIndexByte(line, '\'')
			if end == 0 || !a.read(line[1:end], classUID, true) {
				return false
			}
			line = line[end+1:]
		default:
			token, rest := auditToken(line)
			if nested && classUID == AccountChange && key == "op" && (token == "adding" || token == "deleting") {
				// Auditd emits these two operations with an unquoted space.
				if tail, ok := strings.CutPrefix(rest, " user"); ok && (tail == "" || tail[0] == ' ' || tail[0] == '\t') {
					token, rest = line[:len(line)-len(tail)], tail
				}
			}
			if token == "" {
				return false
			}
			value = auditValue{text: token, kind: '='}
			line = rest
		}
		if line != "" && line[0] != ' ' && line[0] != '\t' {
			return false
		}
		var field *auditValue
		switch key {
		case "auid":
			field = &a.auid
		case "addr":
			field = &a.addr
		case "res":
			field = &a.result
		case "cmd":
			field = &a.cmd
		case "id":
			field = &a.id
		case "acct":
			field = &a.acct
		}
		if field != nil {
			if field.kind != 0 {
				return false
			}
			*field = value
		}
	}
}

func auditToken(line string) (token, rest string) {
	if i := strings.IndexAny(line, " \t"); i >= 0 {
		return line[:i], line[i:]
	}
	return line, ""
}

func (v auditValue) command() string {
	switch v.kind {
	case '"':
		return auditText(v.text)
	case '=':
		data, err := hex.DecodeString(v.text)
		if err == nil {
			return auditText(string(data))
		}
	}
	return ""
}

func auditText(s string) string {
	if !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
		return ""
	}
	return s
}

func auditUID(s string) string {
	uid, err := strconv.ParseUint(s, 10, 32)
	if err != nil || uid == 1<<32-1 { // The Linux unset UID sentinel.
		return ""
	}
	return s
}
