package render

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"

	"github.com/go-chi/chi/v5/middleware"
)

func TestJSON(t *testing.T) {
	req, err := http.NewRequest("GET", "/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		JSON(w, r, map[string]interface{}{"val1": 3, "val2": "test", "val3": map[string]interface{}{"val4": 8}, "val5": []string{"a", "b"}})
	}).ServeHTTP(rr, req)

	if status := rr.Code; status != http.StatusOK {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusOK)
	}

	expected := `{"val1":3,"val2":"test","val3":{"val4":8},"val5":["a","b"]}` + "\n"
	if rr.Body.String() != expected {
		t.Errorf("handler returned unexpected body: got %v want %v", rr.Body.String(), expected)
	}
}

func TestJSONMap(t *testing.T) {
	req, err := http.NewRequest("GET", "/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		JSON(w, r, map[string]interface{}{
			"test1": map[string]interface{}{"val1": 3, "val2": "test", "val3": map[string]interface{}{"val4": 8}, "val5": []string{"a", "b"}},
			"test2": map[string]interface{}{"val1": 3, "val2": "test", "val3": map[string]interface{}{"val4": 8}, "val5": []string{"a", "b"}},
		})
	}).ServeHTTP(rr, req)

	if status := rr.Code; status != http.StatusOK {
		t.Errorf("handler returned wrong status code: got %v want %v", status, http.StatusOK)
	}

	expected := `{"test1":{"val1":3,"val2":"test","val3":{"val4":8},"val5":["a","b"]},"test2":{"val1":3,"val2":"test","val3":{"val4":8},"val5":["a","b"]}}` + "\n"
	if rr.Body.String() != expected {
		t.Errorf("handler returned unexpected body: got %v want %v", rr.Body.String(), expected)
	}
}

// legacyJSON is JSON as it was before encoding moved ahead of the status: the reference for successful responses
func legacyJSON(w http.ResponseWriter, r *http.Request, data interface{}) {
	OK(w, r)
	_ = json.NewEncoder(w).Encode(data)
}

// legacyError is Error as it was before encoding moved ahead of the status: the reference for error responses
func legacyError(w http.ResponseWriter, r *http.Request, apiError APIError) {
	apiError.RequestID = middleware.GetReqID(r.Context())
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(apiError.Status)
	_ = json.NewEncoder(w).Encode(apiError)
}

func serveRecorded(t *testing.T, handler http.HandlerFunc) *httptest.ResponseRecorder {
	t.Helper()
	req, err := http.NewRequest("GET", "/test", nil)
	if err != nil {
		t.Fatal(err)
	}
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	return rr
}

func assertSameResponse(t *testing.T, got *httptest.ResponseRecorder, want *httptest.ResponseRecorder) {
	t.Helper()
	if got.Code != want.Code {
		t.Errorf("status %d, was %d", got.Code, want.Code)
	}
	if !reflect.DeepEqual(got.Header(), want.Header()) {
		t.Errorf("headers %v, were %v", got.Header(), want.Header())
	}
	if !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
		t.Errorf("body %q, was %q", got.Body.String(), want.Body.String())
	}
}

func TestJSONSuccessUnchanged(t *testing.T) {
	values := []interface{}{
		map[string]interface{}{"html": "<b>a & b</b>", "unicode": "été 日本", "n": 1.5, "list": []int{1, 2}},
		[]string{},
		nil,
		"text",
	}
	for _, value := range values {
		got := serveRecorded(t, func(w http.ResponseWriter, r *http.Request) { JSON(w, r, value) })
		want := serveRecorded(t, func(w http.ResponseWriter, r *http.Request) { legacyJSON(w, r, value) })
		assertSameResponse(t, got, want)
	}
}

func TestErrorUnchanged(t *testing.T) {
	for _, apiError := range []APIError{ErrAPIResourceInvalid, ErrAPIDBResourceNotFound, ErrAPISecurityMissingContext} {
		got := serveRecorded(t, func(w http.ResponseWriter, r *http.Request) { Error(w, r, apiError, errors.New("details")) })
		want := serveRecorded(t, func(w http.ResponseWriter, r *http.Request) { legacyError(w, r, apiError) })
		assertSameResponse(t, got, want)
	}
}

func TestJSONEncodingFailure(t *testing.T) {
	rr := serveRecorded(t, func(w http.ResponseWriter, r *http.Request) {
		JSON(w, r, map[string]interface{}{"value": math.NaN()})
	})

	if rr.Code != http.StatusInternalServerError {
		t.Errorf("status %d, want %d", rr.Code, http.StatusInternalServerError)
	}
	decoder := json.NewDecoder(rr.Body)
	var apiError APIError
	if err := decoder.Decode(&apiError); err != nil {
		t.Fatalf("invalid body: %v", err)
	}
	if decoder.More() {
		t.Errorf("the body holds more than one JSON document")
	}
	if apiError.Status != http.StatusInternalServerError || apiError.Code != ErrAPIEncodeJSONBody.Code {
		t.Errorf("unexpected error %+v", apiError)
	}
}
