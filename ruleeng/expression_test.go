package ruleeng

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

// legacyExpression marshals an expression the way Expression.MarshalJSON did up to v5.4.7: only `"` was escaped
type legacyExpression string

func (exp legacyExpression) MarshalJSON() ([]byte, error) {
	buffer := bytes.NewBufferString(`"`)
	buffer.WriteString(strings.Replace(string(exp), "\"", "\\\"", -1))
	buffer.WriteString(`"`)
	return buffer.Bytes(), nil
}

// expressionsThatWorked are expressions without backslash nor control character, that the former encoding handled
var expressionsThatWorked = []string{
	``,
	`"set"`,
	`"create-issue"`,
	`a.b > 10 && c.d == "x"`,
	`fact.aggs["count_a.b"].value >= threshold || !flag`,
	`"\"-11:00\""`[0:0] + `"-11:00"`,
	`"<p style='color:red'>Bonjour {{ .name }} & co</p><br/>" + format_date(now, "02/01/2006")`,
	`'<table class="t"><tr><td>{{ range split .list "," }}{{ . }}{{ end }}</td></tr></table>'`,
	`"été" == lieu && "日本" != pays`,
	"\u2028 \u2029 \u00a0 \x7f",
	`x =~ "[a-z]+" ? "ok" : "ko"`,
}

func TestExpressionMarshalJSONUnchangedForExpressionsThatWorked(t *testing.T) {
	for _, expr := range expressionsThatWorked {
		got, err := Expression(expr).MarshalJSON()
		if err != nil {
			t.Fatalf("MarshalJSON(%q): %v", expr, err)
		}
		legacy, _ := legacyExpression(expr).MarshalJSON()
		if !bytes.Equal(got, legacy) {
			t.Errorf("MarshalJSON(%q) = %s, was %s", expr, got, legacy)
		}
	}
}

func TestRuleJSONUnchangedForExpressionsThatWorked(t *testing.T) {
	type legacyAction struct {
		Name       legacyExpression            `json:"name"`
		Parameters map[string]legacyExpression `json:"parameters"`
	}
	type legacyCase struct {
		Condition legacyExpression `json:"condition"`
		Actions   []legacyAction   `json:"actions"`
	}
	type action struct {
		Name       Expression            `json:"name"`
		Parameters map[string]Expression `json:"parameters"`
	}
	type ruleCase struct {
		Condition Expression `json:"condition"`
		Actions   []action   `json:"actions"`
	}

	for _, expr := range expressionsThatWorked {
		got, err := json.Marshal(ruleCase{
			Condition: Expression(expr),
			Actions:   []action{{Name: `"set"`, Parameters: map[string]Expression{"bodyTemplate": Expression(expr)}}},
		})
		if err != nil {
			t.Fatalf("json.Marshal with %q: %v", expr, err)
		}
		legacy, err := json.Marshal(legacyCase{
			Condition: legacyExpression(expr),
			Actions:   []legacyAction{{Name: `"set"`, Parameters: map[string]legacyExpression{"bodyTemplate": legacyExpression(expr)}}},
		})
		if err != nil {
			t.Fatalf("legacy json.Marshal with %q: %v", expr, err)
		}
		if !bytes.Equal(got, legacy) {
			t.Errorf("json.Marshal with %q:\n got %s\n was %s", expr, got, legacy)
		}
	}
}

func TestExpressionJSONRoundTrip(t *testing.T) {
	expressions := append([]string{
		"a > 1\n  && b < 2",
		"a > 1\r\n&& b < 2",
		"\tx == 1",
		`x =~ "\\d+"`,
		`"line\none"`,
		`"a\"b"`,
		`\`,
		"\x00\x01\x1f",
		`"<p>{{ .name }}</p>\n<p>'quoted'</p>"`,
	}, expressionsThatWorked...)

	for _, expr := range expressions {
		data, err := json.Marshal(Expression(expr))
		if err != nil {
			t.Fatalf("json.Marshal(%q): %v", expr, err)
		}
		if !json.Valid(data) {
			t.Fatalf("json.Marshal(%q) is not valid JSON: %s", expr, data)
		}
		var got Expression
		if err := json.Unmarshal(data, &got); err != nil {
			t.Fatalf("json.Unmarshal(%s): %v", data, err)
		}
		if string(got) != expr {
			t.Errorf("round trip of %q gives %q", expr, got)
		}
	}
}

func TestStoredRuleJSONRoundTrip(t *testing.T) {
	// Rule cases as the former encoding stored them (json.Marshal escapes <, > and & itself)
	// decode and encode back to the same bytes
	stored := `[{"name":"case","condition":"a.b > 10 && c == \"x\"",` +
		`"actions":[{"name":"\"situation-reporting\"","parameters":{"bodyTemplate":"\"<p style='color:red'>{{ .name }}</p>\"",` +
		`"subject":"\"Alerte \" + label"},"enabled":true,"enabledDepends":false,"enableActionCondition":false}],` +
		`"enabled":true,"enableDependsForALLAction":false}]`
	stored = strings.NewReplacer("<", `\u003c`, ">", `\u003e`, "&", `\u0026`).Replace(stored)

	var cases []Case
	if err := json.Unmarshal([]byte(stored), &cases); err != nil {
		t.Fatal(err)
	}
	if got := string(cases[0].Actions[0].Parameters["bodyTemplate"]); got != `"<p style='color:red'>{{ .name }}</p>"` {
		t.Errorf("unexpected bodyTemplate %q", got)
	}

	data, err := json.Marshal(cases)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != stored {
		t.Errorf("cases changed:\n got %s\nwant %s", data, stored)
	}
}

func TestRuleWithMultilineExpressionsCanBeSaved(t *testing.T) {
	rule := DefaultRule{
		Cases: []Case{{
			Name:      "case",
			Condition: "a > 1\n\t&& b =~ \"\\\\d+\"",
			Actions: []ActionDef{{
				Name:       `"situation-reporting"`,
				Parameters: map[string]Expression{"bodyTemplate": "`<p style='color:red'>\n{{ .name }}\n</p>`"},
				Enabled:    true,
			}},
			Enabled: true,
		}},
	}

	data, err := json.Marshal(rule)
	if err != nil {
		t.Fatalf("a rule with a newline, a tab or a backslash cannot be marshalled: %v", err)
	}
	var got DefaultRule
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	if got.Cases[0].Condition != rule.Cases[0].Condition ||
		got.Cases[0].Actions[0].Parameters["bodyTemplate"] != rule.Cases[0].Actions[0].Parameters["bodyTemplate"] {
		t.Errorf("the rule changed: %+v", got)
	}
	if ok, err := got.IsValid(); !ok {
		t.Errorf("the rule is not valid: %v", err)
	}
}
