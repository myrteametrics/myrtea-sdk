package ruleeng

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/myrteametrics/myrtea-sdk/v5/expression"
)

// Expression struct to represent an expression
type Expression string

// EvaluateAsBool evaluates the expression and verifies that the result is the type boolean
// use to evaluate the conditions in the rule cases (conditions should return a boolean as result)
func (exp Expression) EvaluateAsBool(k KnowledgeBase) (bool, error) {
	value, err := expression.Process(expression.LangEval, string(exp), k.GetFacts())

	if err != nil {
		return false, err
	}

	switch v := value.(type) {
	case bool:
		return v, nil
	default:
		return false, errors.New("The result of the expression is not boolean: " + string(exp))
	}
}

// EvaluateAsString evaluates the expression and verifies that the result is the type string
func (exp Expression) EvaluateAsString(k KnowledgeBase) (string, error) {
	value, err := expression.Process(expression.LangEval, string(exp), k.GetFacts())

	if err != nil {
		return "", err
	}

	switch v := value.(type) {
	case string:
		return v, nil
	default:
		return "", errors.New("The result of the expression is not string: " + string(exp))
	}
}

// Evaluate evaluates the expression and return the result as interface{}
func (exp Expression) Evaluate(k KnowledgeBase) (interface{}, error) {
	return expression.Process(expression.LangEval, string(exp), k.GetFacts())
}

// MarshalJSON marshals an Expression to a JSON string.
// Only the characters JSON requires to escape are escaped: the double quote, the backslash and the control
// characters. Every other byte is written as is (unlike json.Marshal, HTML characters, U+2028 and U+2029 are
// not escaped here), so an expression without backslash nor control character is written as it always was.
func (exp Expression) MarshalJSON() ([]byte, error) {
	s := string(exp)
	buffer := bytes.NewBuffer(make([]byte, 0, len(s)+2))
	buffer.WriteByte('"')
	for i := 0; i < len(s); i++ {
		// Multi-byte UTF-8 sequences only hold bytes >= 0x80, which are copied as is
		switch c := s[i]; c {
		case '"':
			buffer.WriteString(`\"`)
		case '\\':
			buffer.WriteString(`\\`)
		case '\n':
			buffer.WriteString(`\n`)
		case '\r':
			buffer.WriteString(`\r`)
		case '\t':
			buffer.WriteString(`\t`)
		default:
			if c < 0x20 {
				fmt.Fprintf(buffer, `\u%04x`, c)
			} else {
				buffer.WriteByte(c)
			}
		}
	}
	buffer.WriteByte('"')
	return buffer.Bytes(), nil
}

// UnmarshalJSON unmashals a quoted json string to Expression
func (exp *Expression) UnmarshalJSON(data []byte) error {
	var expStr string
	err := json.Unmarshal(data, &expStr)
	if err != nil {
		return err
	}
	*exp = Expression(expStr)
	return err
}
