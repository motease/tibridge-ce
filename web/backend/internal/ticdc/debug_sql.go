// Copyright 2026 TenSafe, Inc.

package ticdc

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io"
	"regexp"
	"strconv"
	"strings"
)

// Render only the diagnostic copy. Execution continues to use the original
// parameterized statement. Never turn missing or redacted values into literals.
func renderOracleDebugSQL(query DebugQuery) (string, string) {
	if !query.SQLComplete || query.SQL == "" {
		return "", "SQL 日志片段不完整，暂时无法合并。"
	}
	if strings.Contains(strings.ToLower(query.SQL), "[redacted]") {
		return "", "SQL 含已脱敏内容，无法还原完整语句。"
	}
	type bindValue struct {
		Ordinal int             `json:"ordinal"`
		Name    string          `json:"name"`
		Type    string          `json:"type"`
		Value   json.RawMessage `json:"value"`
	}
	values := map[string]string{}
	if query.BindsComplete {
		var binds []bindValue
		if json.Unmarshal([]byte(query.Binds), &binds) != nil {
			return "", "参数日志格式不完整，暂时无法合并。"
		}
		for _, bind := range binds {
			literal, ok := oracleDebugLiteral(bind.Type, bind.Value)
			if !ok {
				return "", "参数含脱敏值或暂不支持还原的类型，请查看原始参数。"
			}
			key := strings.ToUpper(strings.TrimPrefix(bind.Name, ":"))
			if key == "" {
				if bind.Ordinal < 1 {
					return "", "参数位置缺失，暂时无法合并。"
				}
				key = strconv.Itoa(bind.Ordinal)
			}
			if previous, exists := values[key]; exists && previous != literal {
				return "", "同名参数的值冲突，暂时无法合并。"
			}
			values[key] = literal
		}
	}
	var out strings.Builder
	sql := query.SQL
	for i := 0; i < len(sql); {
		start := i
		switch {
		case strings.HasPrefix(sql[i:], "--"):
			if n := strings.IndexByte(sql[i:], '\n'); n >= 0 {
				i += n + 1
			} else {
				i = len(sql)
			}
		case strings.HasPrefix(sql[i:], "/*"):
			n := strings.Index(sql[i+2:], "*/")
			if n < 0 {
				return "", "SQL 注释不完整，暂时无法合并。"
			}
			i += n + 4
		case (sql[i] == 'q' || sql[i] == 'Q') && i+2 < len(sql) && sql[i+1] == '\'':
			closing := sql[i+2]
			switch closing {
			case '[':
				closing = ']'
			case '{':
				closing = '}'
			case '(':
				closing = ')'
			case '<':
				closing = '>'
			}
			n := strings.Index(sql[i+3:], string([]byte{closing, '\''}))
			if n < 0 {
				return "", "SQL 引号不完整，暂时无法合并。"
			}
			i += n + 5
		case sql[i] == '\'' || sql[i] == '"':
			quote := sql[i]
			i++
			closed := false
			for i < len(sql) {
				if sql[i] != quote {
					i++
					continue
				}
				i++
				if i < len(sql) && sql[i] == quote {
					i++
					continue
				}
				closed = true
				break
			}
			if !closed {
				return "", "SQL 引号不完整，暂时无法合并。"
			}
		case sql[i] == ':' && i+1 < len(sql) && sql[i+1] == '"':
			return "", "暂不支持还原带引号的参数名，请查看原始参数。"
		case sql[i] == ':' && i+1 < len(sql) && oracleDebugBindChar(sql[i+1]):
			i += 2
			for i < len(sql) && oracleDebugBindChar(sql[i]) {
				i++
			}
			key := strings.ToUpper(sql[start+1 : i])
			value, ok := values[key]
			if !ok {
				return "", "部分参数未记录或日志片段不完整，暂时无法合并。"
			}
			out.WriteString(value)
			continue
		default:
			i++
		}
		out.WriteString(sql[start:i])
	}
	return out.String(), ""
}

func oracleDebugBindChar(b byte) bool {
	return b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_' || b == '$' || b == '#'
}

var oracleDebugNumber = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$`)

func oracleDebugLiteral(kind string, raw json.RawMessage) (string, bool) {
	decoder := json.NewDecoder(strings.NewReader(string(raw)))
	decoder.UseNumber()
	var value any
	if decoder.Decode(&value) != nil || decoder.Decode(new(any)) != io.EOF {
		return "", false
	}
	if value == nil {
		return "NULL", true
	}
	switch kind {
	case "string":
		v, ok := value.(string)
		if !ok || strings.Contains(strings.ToLower(v), "[redacted]") {
			return "", false
		}
		return "'" + strings.ReplaceAll(v, "'", "''") + "'", true
	case "int", "int32", "int64", "float32", "float64":
		v, ok := value.(json.Number)
		if !ok || !oracleDebugNumber.MatchString(string(v)) {
			return "", false
		}
		return string(v), true
	case "[]uint8":
		v, ok := value.(string)
		if !ok {
			return "", false
		}
		decoded, err := base64.StdEncoding.DecodeString(v)
		if err != nil {
			return "", false
		}
		return "HEXTORAW('" + strings.ToUpper(hex.EncodeToString(decoded)) + "')", true
	default:
		// In particular, do not guess Oracle DATE/TIMESTAMP or BOOLEAN bind
		// semantics from a Go type and a formatted log value.
		return "", false
	}
}
