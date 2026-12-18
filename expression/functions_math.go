package expression

import (
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

// Usage: <value> [<value>...]
func length(input interface{}) (interface{}, error) {
	switch v := input.(type) {
	case []string:
		return (float64)(len(v)), nil
	case []int:
		return (float64)(len(v)), nil
	case []float64:
		return (float64)(len(v)), nil
	case []interface{}:
		return (float64)(len(v)), nil
	case string, int, float64, interface{}:
		return (float64)(1), nil
	default:
		return nil, errors.New("Not suported input type in function length")
	}
}

// Usage: max(<array>)
// The array holds numbers (or numeric strings), or strings compared as text
func mathMax(input interface{}) (interface{}, error) {
	switch v := input.(type) {
	case []int:
		return maxInts(v), nil
	case []string:
		return maxStrings(v), nil
	case []float64:
		return maxFloats(v), nil
	case []interface{}:
		if len(v) == 0 {
			return nil, errors.New("max() expects a non-empty array")
		}
		if numbers, ok := arrayAsNumbers(v); ok {
			return maxFloats(numbers), nil
		}
		if texts, ok := arrayAsStrings(v); ok {
			return maxStrings(texts), nil
		}
	}
	return nil, errors.New("max() expects an array of numbers or of strings")
}

// Usage: min(<array>)
// The array holds numbers (or numeric strings), or strings compared as text
func mathMin(input interface{}) (interface{}, error) {
	switch v := input.(type) {
	case []int:
		return minInts(v), nil
	case []string:
		return minStrings(v), nil
	case []float64:
		return minFloats(v), nil
	case []interface{}:
		if len(v) == 0 {
			return nil, errors.New("min() expects a non-empty array")
		}
		if numbers, ok := arrayAsNumbers(v); ok {
			return minFloats(numbers), nil
		}
		if texts, ok := arrayAsStrings(v); ok {
			return minStrings(texts), nil
		}
	}
	return nil, errors.New("min() expects an array of numbers or of strings")
}

// Usage: sum(<array>)
// The array holds numbers or numeric strings
func sum(input interface{}) (interface{}, error) {
	switch v := input.(type) {
	case []int:
		return sumInts(v), nil
	case []float64:
		return sumFloats(v), nil
	case []interface{}:
		if len(v) == 0 {
			return nil, errors.New("sum() expects a non-empty array")
		}
		if numbers, ok := arrayAsNumbers(v); ok {
			return sumFloats(numbers), nil
		}
	}
	return nil, errors.New("sum() expects an array of numbers")
}

// Usage: average(<array>)
// The array holds numbers or numeric strings
func average(input interface{}) (interface{}, error) {
	switch v := input.(type) {
	case []int:
		return averageInts(v), nil
	case []float64:
		return averageFloats(v), nil
	case []interface{}:
		if len(v) == 0 {
			return nil, errors.New("average() expects a non-empty array")
		}
		if numbers, ok := arrayAsNumbers(v); ok {
			return averageFloats(numbers), nil
		}
	}
	return nil, errors.New("average() expects an array of numbers")
}

// arrayAsNumbers converts an array written in an expression or read from fact data to numbers.
// Every element must be a number or a string holding a finite number.
func arrayAsNumbers(values []interface{}) ([]float64, bool) {
	numbers := make([]float64, 0, len(values))
	for _, value := range values {
		if n, ok := toFloat64(value); ok {
			numbers = append(numbers, n)
			continue
		}
		text, ok := value.(string)
		if !ok {
			return nil, false
		}
		n, err := strconv.ParseFloat(strings.TrimSpace(text), 64)
		if err != nil || math.IsNaN(n) || math.IsInf(n, 0) {
			return nil, false
		}
		numbers = append(numbers, n)
	}
	return numbers, true
}

// arrayAsStrings returns the elements of an array when they are all strings
func arrayAsStrings(values []interface{}) ([]string, bool) {
	texts := make([]string, 0, len(values))
	for _, value := range values {
		text, ok := value.(string)
		if !ok {
			return nil, false
		}
		texts = append(texts, text)
	}
	return texts, true
}

func maxInts(input []int) float64 {
	if len(input) == 0 {
		return 0
	}
	max := input[0]
	for _, v := range input {
		if max < v {
			max = v
		}
	}
	return (float64)(max)
}

func maxFloats(input []float64) float64 {
	if len(input) == 0 {
		return 0
	}
	maxVal := input[0]
	for _, v := range input {
		if maxVal < v {
			maxVal = v
		}
	}
	return maxVal
}

func maxStrings(input []string) string {
	if len(input) == 0 {
		return ""
	}
	maxVal := input[0]
	for _, v := range input {
		if maxVal < v {
			maxVal = v
		}
	}
	return maxVal
}

func minInts(input []int) float64 {
	if len(input) == 0 {
		return 0
	}
	minVal := input[0]
	for _, v := range input {
		if minVal > v {
			minVal = v
		}
	}
	return (float64)(minVal)
}

func minFloats(input []float64) float64 {
	if len(input) == 0 {
		return 0
	}
	minVal := input[0]
	for _, v := range input {
		if minVal > v {
			minVal = v
		}
	}
	return minVal
}

func minStrings(input []string) string {
	if len(input) == 0 {
		return ""
	}
	minVal := input[0]
	for _, v := range input {
		if minVal > v {
			minVal = v
		}
	}
	return minVal
}

func sumInts(input []int) float64 {
	sumVal := 0
	for _, v := range input {
		sumVal = sumVal + v
	}
	return (float64)(sumVal)
}

func sumFloats(input []float64) float64 {
	sumVal := (float64)(0)
	for _, v := range input {
		sumVal = sumVal + v
	}
	return sumVal
}

func averageInts(input []int) float64 {
	if len(input) == 0 {
		return 0
	}
	return sumInts(input) / (float64)(len(input))
}

func averageFloats(input []float64) float64 {
	if len(input) == 0 {
		return 0
	}
	return sumFloats(input) / (float64)(len(input))
}

// roundToDecimal rounds a number to a specific number of decimal places
func roundToDecimal(input interface{}, decimalPlaces interface{}) (interface{}, error) {
	floatInput, ok := input.(float64)
	if !ok {
		return nil, errors.New("first argument must be a float64")
	}

	var intDecimalPlaces int
	switch dp := decimalPlaces.(type) {
	case float64:
		intDecimalPlaces = int(dp)
	case int:
		intDecimalPlaces = dp
	default:
		return nil, errors.New("second argument must be an int or a float64 representing an int")
	}

	if intDecimalPlaces < 0 {
		return nil, errors.New("decimal places must be non-negative")
	}

	shifted := floatInput * math.Pow(10, float64(intDecimalPlaces))
	rounded := math.Round(shifted)
	return rounded / math.Pow(10, float64(intDecimalPlaces)), nil
}

func safeDivide(dividend interface{}, divisor interface{}) float64 {
	floatDividend, _ := convertAsFloat(dividend)
	floatDivisor, err := convertAsFloat(divisor)

	if err != nil || floatDivisor == 0 {
		return 0
	}

	return floatDividend / floatDivisor
}

func numberWithoutExponent(value interface{}) (interface{}, error) {
	floatValue, err := convertAsFloat(value)

	if err != nil {
		return value, fmt.Errorf("Unable to parse this value as a float : %v", value)
	}

	return strconv.FormatFloat(floatValue, 'f', -1, 64), nil
}

func absoluteValue(number interface{}) (interface{}, error) {
	floatValue, err := convertAsFloat(number)
	if err != nil {
		return float64(0), fmt.Errorf("Unable to parse this value as a float : %v", number)
	}

	return math.Abs(floatValue), nil
}
