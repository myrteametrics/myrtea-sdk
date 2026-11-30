package expression

import (
	"strings"
	"testing"
)

// Arrays written in an expression or read from fact data are []interface{}, not Go-typed slices
func TestMathFunctionsOnExpressionArrays(t *testing.T) {
	variables := map[string]interface{}{
		"fact": map[string]interface{}{
			"values": []interface{}{3.0, 1.0, 2.0},
			"texts":  []interface{}{"10", "9.5", "11"},
			"names":  []interface{}{"b", "c", "a"},
		},
	}
	testCases := []struct {
		expr     string
		expected interface{}
	}{
		{`max([1, 3, 2])`, 3.0},
		{`min([1, 3, 2])`, 1.0},
		{`sum([1, 3, 2])`, 6.0},
		{`average([1, 3, 2])`, 2.0},
		{`max(fact.values)`, 3.0},
		{`min(fact.values)`, 1.0},
		{`sum(fact.values)`, 6.0},
		{`average(fact.values)`, 2.0},
		// Numeric strings are numbers, compared as numbers
		{`max(fact.texts)`, 11.0},
		{`min(fact.texts)`, 9.5},
		{`sum(fact.texts)`, 30.5},
		{`average(["1", 2])`, 1.5},
		// Other strings are compared as text by max and min
		{`max(fact.names)`, "c"},
		{`min(fact.names)`, "a"},
		{`max([-1.5])`, -1.5},
	}
	for _, tc := range testCases {
		got, err := Process(LangEval, tc.expr, variables)
		if err != nil || got != tc.expected {
			t.Errorf("%s = %v (%v), expected %v", tc.expr, got, err, tc.expected)
		}
	}
}

func TestMathFunctionsOnInvalidArrays(t *testing.T) {
	testCases := []struct {
		expr    string
		message string
	}{
		{`max([])`, "max() expects a non-empty array"},
		{`min([])`, "min() expects a non-empty array"},
		{`sum([])`, "sum() expects a non-empty array"},
		{`average([])`, "average() expects a non-empty array"},
		{`max([1, "a"])`, "max() expects an array of numbers or of strings"},
		{`min([true])`, "min() expects an array of numbers or of strings"},
		{`sum(["a"])`, "sum() expects an array of numbers"},
		{`average([1, {}])`, "average() expects an array of numbers"},
		{`sum(["NaN"])`, "sum() expects an array of numbers"},
		{`max(1)`, "max() expects an array of numbers or of strings"},
		{`sum("1")`, "sum() expects an array of numbers"},
	}
	for _, tc := range testCases {
		_, err := Process(LangEval, tc.expr, map[string]interface{}{})
		if err == nil || !strings.Contains(err.Error(), tc.message) {
			t.Errorf("%s: error %v, expected %q", tc.expr, err, tc.message)
		}
	}
}
