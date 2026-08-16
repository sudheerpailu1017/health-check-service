package main

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/sudheerpailu/health-check-service/internal/domain"
)

type stableError struct {
	code    string
	message string
}

var expectedErrors = map[string]stableError{
	"GET /healthz 405":                           {"method_not_allowed", "method not allowed"},
	"GET /healthz 500":                           {"internal_error", "internal server error"},
	"GET /readyz 405":                            {"method_not_allowed", "method not allowed"},
	"GET /readyz 500":                            {"internal_error", "internal server error"},
	"GET /readyz 503":                            {"not_ready", "service is not ready"},
	"GET /metrics 405":                           {"method_not_allowed", "method not allowed"},
	"GET /metrics 500":                           {"internal_error", "internal server error"},
	"GET /api/v1/endpoints 400":                  {"invalid_query", "invalid query"},
	"GET /api/v1/endpoints 401":                  {"unauthorized", "authentication required"},
	"GET /api/v1/endpoints 405":                  {"method_not_allowed", "method not allowed"},
	"GET /api/v1/endpoints 500":                  {"internal_error", "internal server error"},
	"POST /api/v1/endpoints 400":                 {"invalid_request", "invalid request"},
	"POST /api/v1/endpoints 401":                 {"unauthorized", "authentication required"},
	"POST /api/v1/endpoints 405":                 {"method_not_allowed", "method not allowed"},
	"POST /api/v1/endpoints 409":                 {"endpoint_already_exists", "endpoint already exists"},
	"POST /api/v1/endpoints 500":                 {"internal_error", "internal server error"},
	"GET /api/v1/endpoints/{id} 400":             {"invalid_endpoint_id", "invalid endpoint ID"},
	"GET /api/v1/endpoints/{id} 401":             {"unauthorized", "authentication required"},
	"GET /api/v1/endpoints/{id} 404":             {"endpoint_not_found", "endpoint not found"},
	"GET /api/v1/endpoints/{id} 405":             {"method_not_allowed", "method not allowed"},
	"GET /api/v1/endpoints/{id} 500":             {"internal_error", "internal server error"},
	"DELETE /api/v1/endpoints/{id} 400":          {"invalid_endpoint_id", "invalid endpoint ID"},
	"DELETE /api/v1/endpoints/{id} 401":          {"unauthorized", "authentication required"},
	"DELETE /api/v1/endpoints/{id} 404":          {"endpoint_not_found", "endpoint not found"},
	"DELETE /api/v1/endpoints/{id} 405":          {"method_not_allowed", "method not allowed"},
	"DELETE /api/v1/endpoints/{id} 409":          {"endpoint_must_be_disabled", "endpoint must be disabled"},
	"DELETE /api/v1/endpoints/{id} 500":          {"internal_error", "internal server error"},
	"POST /api/v1/endpoints/{id}/disable 400":    {"invalid_endpoint_id", "invalid endpoint ID"},
	"POST /api/v1/endpoints/{id}/disable 401":    {"unauthorized", "authentication required"},
	"POST /api/v1/endpoints/{id}/disable 404":    {"endpoint_not_found", "endpoint not found"},
	"POST /api/v1/endpoints/{id}/disable 405":    {"method_not_allowed", "method not allowed"},
	"POST /api/v1/endpoints/{id}/disable 409":    {"endpoint_state_conflict", "endpoint state conflict"},
	"POST /api/v1/endpoints/{id}/disable 500":    {"internal_error", "internal server error"},
	"POST /api/v1/endpoints/{id}/enable 400":     {"invalid_endpoint_id", "invalid endpoint ID"},
	"POST /api/v1/endpoints/{id}/enable 401":     {"unauthorized", "authentication required"},
	"POST /api/v1/endpoints/{id}/enable 404":     {"endpoint_not_found", "endpoint not found"},
	"POST /api/v1/endpoints/{id}/enable 405":     {"method_not_allowed", "method not allowed"},
	"POST /api/v1/endpoints/{id}/enable 409":     {"endpoint_state_conflict", "endpoint state conflict"},
	"POST /api/v1/endpoints/{id}/enable 500":     {"internal_error", "internal server error"},
	"GET /api/v1/endpoints/{id}/history 401":     {"unauthorized", "authentication required"},
	"GET /api/v1/endpoints/{id}/history 404":     {"endpoint_not_found", "endpoint not found"},
	"GET /api/v1/endpoints/{id}/history 405":     {"method_not_allowed", "method not allowed"},
	"GET /api/v1/endpoints/{id}/history 500":     {"internal_error", "internal server error"},
	"GET /api/v1/endpoints/{id}/transitions 401": {"unauthorized", "authentication required"},
	"GET /api/v1/endpoints/{id}/transitions 404": {"endpoint_not_found", "endpoint not found"},
	"GET /api/v1/endpoints/{id}/transitions 405": {"method_not_allowed", "method not allowed"},
	"GET /api/v1/endpoints/{id}/transitions 500": {"internal_error", "internal server error"},
}

var expectedMixedErrors = map[string][]stableError{
	"GET /api/v1/endpoints/{id}/history 400": {
		{"invalid_endpoint_id", "invalid endpoint ID"},
		{"invalid_query", "invalid query"},
	},
	"GET /api/v1/endpoints/{id}/transitions 400": {
		{"invalid_endpoint_id", "invalid endpoint ID"},
		{"invalid_query", "invalid query"},
	},
}

var expectedStatuses = map[string][]string{
	"GET /healthz":                           {"200", "405", "500"},
	"GET /readyz":                            {"200", "405", "500", "503"},
	"GET /metrics":                           {"200", "405", "500"},
	"GET /api/v1/endpoints":                  {"200", "400", "401", "405", "500"},
	"POST /api/v1/endpoints":                 {"201", "400", "401", "405", "409", "500"},
	"GET /api/v1/endpoints/{id}":             {"200", "400", "401", "404", "405", "500"},
	"DELETE /api/v1/endpoints/{id}":          {"204", "400", "401", "404", "405", "409", "500"},
	"POST /api/v1/endpoints/{id}/disable":    {"200", "400", "401", "404", "405", "409", "500"},
	"POST /api/v1/endpoints/{id}/enable":     {"200", "400", "401", "404", "405", "409", "500"},
	"GET /api/v1/endpoints/{id}/history":     {"200", "400", "401", "404", "405", "500"},
	"GET /api/v1/endpoints/{id}/transitions": {"200", "400", "401", "404", "405", "500"},
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintln(os.Stderr, "usage: openapi-contract-check <dereferenced-openapi.json>")
		os.Exit(2)
	}
	encoded, err := os.ReadFile(os.Args[1])
	if err != nil {
		panic(err)
	}
	var document map[string]any
	if err := json.Unmarshal(encoded, &document); err != nil {
		panic(err)
	}

	var failures []string
	checkCursorExamples(document, &failures)
	checkOperationPageCursorExamples(document, &failures)
	checkStatusSets(document, &failures)
	checkErrorContracts(document, &failures)
	checkMixedErrorContracts(document, &failures)
	checkURLPattern(document, &failures)
	checkHistoryContracts(document, &failures)
	checkUniqueOperationIDs(document, &failures)
	if len(failures) != 0 {
		sort.Strings(failures)
		for _, failure := range failures {
			fmt.Println("FAIL:", failure)
		}
		os.Exit(1)
	}
	fmt.Println("PASS: all cursor examples decode and operation page cursors match their final displayed row")
	fmt.Printf("PASS: all %d current operations publish exactly their runtime status sets\n", len(expectedStatuses))
	fmt.Printf("PASS: %d operation-specific single-error responses constrain exact runtime code and message\n", len(expectedErrors))
	fmt.Printf("PASS: %d mixed-error responses constrain every exact runtime alternative with oneOf\n", len(expectedMixedErrors))
	fmt.Println("PASS: URL schema accepts mixed-case HTTP/HTTPS and rejects non-HTTP schemes")
	fmt.Println("PASS: history and transition operations publish exact query, page, item, route, and relationship contracts (forbidden combinations mutation-tested)")
	fmt.Println("PASS: all operation IDs are present and unique")
}

func checkStatusSets(document map[string]any, failures *[]string) {
	for operation, expected := range expectedStatuses {
		parts := strings.Split(operation, " ")
		responses, ok := lookup(document, "paths", parts[1], strings.ToLower(parts[0]), "responses").(map[string]any)
		if !ok {
			*failures = append(*failures, operation+" responses are missing")
			continue
		}
		actual := make([]string, 0, len(responses))
		for status := range responses {
			actual = append(actual, status)
		}
		sort.Strings(actual)
		if !slices.Equal(actual, expected) {
			*failures = append(*failures, fmt.Sprintf("%s publishes statuses %v, want exact runtime set %v", operation, actual, expected))
		}
	}
}

func checkCursorExamples(document map[string]any, failures *[]string) {
	found := 0
	var walk func(any, []string)
	walk = func(value any, path []string) {
		switch typed := value.(type) {
		case map[string]any:
			for key, child := range typed {
				childPath := append(append([]string(nil), path...), key)
				if encoded, ok := child.(string); ok && isCursorExample(key, path) {
					found++
					joined := strings.ToLower(strings.Join(childPath, "/"))
					var err error
					switch {
					case strings.Contains(joined, "transition"):
						_, err = domain.DecodeTransitionCursor(encoded)
					case strings.Contains(joined, "history"):
						_, err = domain.DecodeHistoryCursor(encoded)
					default:
						_, err = domain.DecodeEndpointCursor(encoded)
					}
					if err != nil {
						*failures = append(*failures, fmt.Sprintf("cursor example at %s is rejected by runtime decoder: %v", strings.Join(childPath, "/"), err))
					}
				}
				walk(child, childPath)
			}
		case []any:
			for index, child := range typed {
				walk(child, append(append([]string(nil), path...), fmt.Sprint(index)))
			}
		}
	}
	walk(document, nil)
	if found == 0 {
		*failures = append(*failures, "no cursor examples found")
	}
}

func checkOperationPageCursorExamples(document map[string]any, failures *[]string) {
	operations := []struct {
		path, timestampField string
		transition           bool
	}{
		{path: "/api/v1/endpoints/{id}/history", timestampField: "checked_at"},
		{path: "/api/v1/endpoints/{id}/transitions", timestampField: "transitioned_at", transition: true},
	}
	for _, operation := range operations {
		example, ok := lookup(document, "paths", operation.path, "get", "responses", "200", "content", "application/json", "example").(map[string]any)
		if !ok {
			*failures = append(*failures, "GET "+operation.path+" 200 operation example is missing")
			continue
		}
		items, ok := example["items"].([]any)
		if !ok || len(items) == 0 {
			*failures = append(*failures, "GET "+operation.path+" 200 operation example has no final displayed row")
			continue
		}
		final, ok := items[len(items)-1].(map[string]any)
		if !ok {
			*failures = append(*failures, "GET "+operation.path+" 200 final example row is not an object")
			continue
		}
		id, idErr := uuid.Parse(stringValue(final["id"]))
		timestamp, timestampErr := time.Parse(time.RFC3339Nano, stringValue(final[operation.timestampField]))
		encoded, cursorOK := example["next_cursor"].(string)
		if idErr != nil || timestampErr != nil || !cursorOK || encoded == "" {
			*failures = append(*failures, "GET "+operation.path+" 200 final row or next_cursor example is malformed")
			continue
		}
		if operation.transition {
			cursor, err := domain.DecodeTransitionCursor(encoded)
			if err != nil || cursor.ID != id || !cursor.TransitionedAt.Equal(timestamp) {
				*failures = append(*failures, "GET "+operation.path+" 200 next_cursor does not encode the final row's (transitioned_at,id) tuple")
			}
			continue
		}
		cursor, err := domain.DecodeHistoryCursor(encoded)
		if err != nil || cursor.ID != id || !cursor.CheckedAt.Equal(timestamp) {
			*failures = append(*failures, "GET "+operation.path+" 200 next_cursor does not encode the final row's (checked_at,id) tuple")
		}
	}
}

func isCursorExample(key string, parentPath []string) bool {
	if key == "next_cursor" {
		return true
	}
	return key == "example" && strings.Contains(strings.ToLower(strings.Join(parentPath, "/")), "cursor")
}

func checkErrorContracts(document map[string]any, failures *[]string) {
	for operationStatus, expected := range expectedErrors {
		parts := strings.Split(operationStatus, " ")
		method, path, status := strings.ToLower(parts[0]), parts[1], parts[2]
		response, ok := lookup(document, "paths", path, method, "responses", status).(map[string]any)
		if !ok {
			*failures = append(*failures, operationStatus+" response is missing")
			continue
		}
		schema := lookup(response, "content", "application/json", "schema")
		code, message, ok := findErrorConst(schema)
		if !ok {
			*failures = append(*failures, operationStatus+" schema does not constrain an exact error code and message")
			continue
		}
		if code != expected.code || message != expected.message {
			*failures = append(*failures, fmt.Sprintf("%s schema constrains %q/%q, want %q/%q", operationStatus, code, message, expected.code, expected.message))
		}
		example := lookup(response, "content", "application/json", "example", "error")
		if exampleMap, ok := example.(map[string]any); !ok || exampleMap["code"] != expected.code || exampleMap["message"] != expected.message {
			*failures = append(*failures, operationStatus+" example does not match the exact runtime error")
		}
	}
}

func checkMixedErrorContracts(document map[string]any, failures *[]string) {
	for operationStatus, expected := range expectedMixedErrors {
		parts := strings.Split(operationStatus, " ")
		method, path, status := strings.ToLower(parts[0]), parts[1], parts[2]
		response, ok := lookup(document, "paths", path, method, "responses", status).(map[string]any)
		if !ok {
			*failures = append(*failures, operationStatus+" response is missing")
			continue
		}
		schema, _ := lookup(response, "content", "application/json", "schema").(map[string]any)
		alternatives, ok := schema["oneOf"].([]any)
		if !ok || len(alternatives) != len(expected) {
			*failures = append(*failures, operationStatus+" must use exact oneOf error alternatives")
			continue
		}
		actual := make(map[stableError]struct{}, len(alternatives))
		for _, alternative := range alternatives {
			code, message, ok := findErrorConst(alternative)
			if !ok {
				*failures = append(*failures, operationStatus+" has an alternative without an exact error const")
				continue
			}
			actual[stableError{code: code, message: message}] = struct{}{}
		}
		examples, _ := lookup(response, "content", "application/json", "examples").(map[string]any)
		for _, want := range expected {
			if _, ok := actual[want]; !ok {
				*failures = append(*failures, fmt.Sprintf("%s lacks exact %q/%q alternative", operationStatus, want.code, want.message))
			}
			foundExample := false
			for _, encodedExample := range examples {
				body, _ := lookup(encodedExample, "value", "error").(map[string]any)
				if body["code"] == want.code && body["message"] == want.message {
					foundExample = true
				}
			}
			if !foundExample {
				*failures = append(*failures, fmt.Sprintf("%s lacks accurate %q example", operationStatus, want.code))
			}
		}
	}
}

func findErrorConst(value any) (string, string, bool) {
	switch typed := value.(type) {
	case map[string]any:
		if constant, ok := typed["const"].(map[string]any); ok {
			if body, ok := constant["error"].(map[string]any); ok {
				code, codeOK := body["code"].(string)
				message, messageOK := body["message"].(string)
				if codeOK && messageOK {
					return code, message, true
				}
			}
		}
		for _, child := range typed {
			if code, message, ok := findErrorConst(child); ok {
				return code, message, true
			}
		}
	case []any:
		for _, child := range typed {
			if code, message, ok := findErrorConst(child); ok {
				return code, message, true
			}
		}
	}
	return "", "", false
}

func checkURLPattern(document map[string]any, failures *[]string) {
	pattern, ok := lookup(document, "components", "schemas", "CreateEndpointRequest", "properties", "url", "pattern").(string)
	if !ok {
		*failures = append(*failures, "create URL schema has no executable HTTP/HTTPS scheme constraint")
		return
	}
	compiled, err := regexp.Compile(pattern)
	if err != nil {
		*failures = append(*failures, "create URL pattern is invalid: "+err.Error())
		return
	}
	for _, accepted := range []string{"http://example.net/health", "HTTPS://example.net/health", "HtTpS://example.net/health"} {
		if !compiled.MatchString(accepted) {
			*failures = append(*failures, fmt.Sprintf("create URL pattern rejects runtime-accepted %q", accepted))
		}
	}
	if compiled.MatchString("ftp://example.net/health") {
		*failures = append(*failures, "create URL pattern accepts non-HTTP FTP scheme")
	}
}

func checkHistoryContracts(document map[string]any, failures *[]string) {
	operations := []struct {
		path, itemSchema, pageSchema string
		itemFields                   []string
	}{
		{
			path: "/api/v1/endpoints/{id}/history", itemSchema: "HistoryItem", pageSchema: "HistoryPage",
			itemFields: []string{"id", "scheduled_for", "checked_at", "status_code", "latency_ms", "state", "error_type"},
		},
		{
			path: "/api/v1/endpoints/{id}/transitions", itemSchema: "TransitionItem", pageSchema: "TransitionPage",
			itemFields: []string{"id", "scheduled_for", "transitioned_at", "from_state", "to_state"},
		},
	}
	for _, expected := range operations {
		pathObject, ok := lookup(document, "paths", expected.path).(map[string]any)
		if !ok {
			*failures = append(*failures, expected.path+" path is missing")
			continue
		}
		if _, present := pathObject["delete"]; present {
			*failures = append(*failures, expected.path+" publishes forbidden history-only DELETE")
		}
		operation, ok := pathObject["get"].(map[string]any)
		if !ok {
			*failures = append(*failures, "GET "+expected.path+" is missing")
			continue
		}
		parameters := append(parameterObjects(pathObject["parameters"]), parameterObjects(operation["parameters"])...)
		byName := make(map[string]map[string]any, len(parameters))
		for _, parameter := range parameters {
			name, _ := parameter["name"].(string)
			byName[name] = parameter
		}
		if !sameStringSet(parameterNames(byName), []string{"id", "from", "to", "cursor", "limit"}) {
			*failures = append(*failures, fmt.Sprintf("GET %s parameters are %v, want id/from/to/cursor/limit", expected.path, parameterNames(byName)))
		}
		idSchema, _ := byName["id"]["schema"].(map[string]any)
		if byName["id"]["required"] != true || byName["id"]["in"] != "path" || idSchema["type"] != "string" || idSchema["format"] != "uuid" {
			*failures = append(*failures, "GET "+expected.path+" has an incorrect required UUID path parameter")
		}
		for name, defaultValue := range map[string]string{
			"from": "1970-01-01T00:00:00Z",
			"to":   "9999-12-31T23:59:59.999999999Z",
		} {
			parameter := byName[name]
			schema, _ := parameter["schema"].(map[string]any)
			description, _ := parameter["description"].(string)
			if parameter["required"] == true || schema["type"] != "string" || schema["format"] != "date-time" || schema["default"] != defaultValue ||
				!strings.Contains(strings.ToLower(description), "all-history") {
				*failures = append(*failures, fmt.Sprintf("GET %s %s parameter lacks its stable optional all-history default", expected.path, name))
			}
		}
		fromDescription, _ := byName["from"]["description"].(string)
		toDescription, _ := byName["to"]["description"].(string)
		if !strings.Contains(strings.ToLower(fromDescription), "inclusive") || !strings.Contains(strings.ToLower(toDescription), "exclusive") {
			*failures = append(*failures, "GET "+expected.path+" does not document [from,to) semantics")
		}
		limitSchema, _ := byName["limit"]["schema"].(map[string]any)
		if limitSchema["type"] != "integer" || limitSchema["minimum"] != float64(1) || limitSchema["maximum"] != float64(200) || limitSchema["default"] != float64(50) {
			*failures = append(*failures, "GET "+expected.path+" has incorrect limit contract")
		}
		cursorSchema, _ := byName["cursor"]["schema"].(map[string]any)
		cursorDescription, _ := byName["cursor"]["description"].(string)
		if cursorSchema["type"] != "string" || cursorSchema["minLength"] != float64(1) || !strings.Contains(strings.ToLower(cursorDescription), "opaque") {
			*failures = append(*failures, "GET "+expected.path+" has incorrect opaque cursor contract")
		}

		page := lookup(document, "components", "schemas", expected.pageSchema)
		checkExactObjectSchema(page, expected.pageSchema, []string{"items", "next_cursor"}, []string{"items"}, failures)
		checkPageTypes(page, expected.pageSchema, failures)
		responsePage := lookup(operation, "responses", "200", "content", "application/json", "schema")
		checkExactObjectSchema(responsePage, "GET "+expected.path+" 200 schema", []string{"items", "next_cursor"}, []string{"items"}, failures)
		item := lookup(document, "components", "schemas", expected.itemSchema)
		checkExactObjectSchema(item, expected.itemSchema, expected.itemFields, expected.itemFields, failures)
		if expected.itemSchema == "HistoryItem" {
			checkHistoryItemTypes(item, failures)
			checkHistoryItemRelationships(item, failures)
		} else {
			checkTransitionItemTypes(item, failures)
			checkTransitionItemRelationships(item, failures)
		}
		allow := lookup(operation, "responses", "405", "headers", "Allow", "schema", "const")
		if allow != "GET" {
			*failures = append(*failures, "GET "+expected.path+" does not document exact Allow: GET")
		}
	}
}

type historyOutcome struct {
	state      string
	statusCode *int
	errorType  string
}

func checkHistoryItemRelationships(value any, failures *[]string) {
	schema, _ := value.(map[string]any)
	alternatives, ok := schema["oneOf"].([]any)
	if !ok || len(alternatives) != 3 {
		*failures = append(*failures, "HistoryItem must use exactly three oneOf alternatives for healthy HTTP, unhealthy HTTP, and unhealthy transport results")
		return
	}
	status100, status200, status599 := 100, 200, 599
	statuses := []*int{nil, &status100, &status200, &status599}
	errorTypes := []string{"", "none", "timeout", "dns", "connection", "tls", "internal"}
	for _, state := range []string{"unknown", "healthy", "unhealthy"} {
		for _, statusCode := range statuses {
			for _, errorType := range errorTypes {
				outcome := historyOutcome{state: state, statusCode: statusCode, errorType: errorType}
				matches := matchingHistoryAlternatives(alternatives, outcome)
				want := 0
				if runtimeAllowsHistoryOutcome(outcome) {
					want = 1
				}
				if matches != want {
					*failures = append(*failures, fmt.Sprintf("HistoryItem relationship schema matches outcome %+v %d times, want %d", outcome, matches, want))
				}
			}
		}
	}
	status99, status600 := 99, 600
	for _, outcome := range []historyOutcome{
		{state: "unhealthy", statusCode: &status99, errorType: "none"},
		{state: "unhealthy", statusCode: &status600, errorType: "none"},
		{state: "unhealthy", errorType: "arbitrary"},
	} {
		if matches := matchingHistoryAlternatives(alternatives, outcome); matches != 0 {
			*failures = append(*failures, fmt.Sprintf("HistoryItem relationship schema accepts forbidden boundary/arbitrary outcome %+v", outcome))
		}
	}
}

func runtimeAllowsHistoryOutcome(outcome historyOutcome) bool {
	if outcome.state == "healthy" {
		return outcome.statusCode != nil && outcome.errorType == ""
	}
	if outcome.state != "unhealthy" {
		return false
	}
	if outcome.statusCode != nil {
		return outcome.errorType == "none"
	}
	return slices.Contains([]string{"timeout", "dns", "connection", "tls", "internal"}, outcome.errorType)
}

func matchingHistoryAlternatives(alternatives []any, outcome historyOutcome) int {
	matches := 0
	for _, encoded := range alternatives {
		alternative, _ := encoded.(map[string]any)
		properties, _ := alternative["properties"].(map[string]any)
		state, _ := properties["state"].(map[string]any)
		status, _ := properties["status_code"].(map[string]any)
		errorType, _ := properties["error_type"].(map[string]any)
		if state["const"] != outcome.state || !statusSchemaMatches(status, outcome.statusCode) || !stringSchemaMatches(errorType, outcome.errorType) {
			continue
		}
		matches++
	}
	return matches
}

func statusSchemaMatches(schema map[string]any, statusCode *int) bool {
	if statusCode == nil {
		return schema["type"] == "null"
	}
	minimum, minimumOK := schema["minimum"].(float64)
	maximum, maximumOK := schema["maximum"].(float64)
	return schema["type"] == "integer" && minimumOK && maximumOK && float64(*statusCode) >= minimum && float64(*statusCode) <= maximum
}

func stringSchemaMatches(schema map[string]any, value string) bool {
	if constant, ok := schema["const"].(string); ok {
		return value == constant
	}
	return slices.Contains(anyStringsFrom(schema, "enum"), value)
}

func checkTransitionItemRelationships(value any, failures *[]string) {
	schema, _ := value.(map[string]any)
	alternatives, ok := schema["oneOf"].([]any)
	if !ok || len(alternatives) != 6 {
		*failures = append(*failures, "TransitionItem must use exactly six oneOf alternatives for the unequal state pairs")
		return
	}
	states := []string{"unknown", "healthy", "unhealthy"}
	for _, from := range states {
		for _, to := range states {
			matches := matchingTransitionAlternatives(alternatives, from, to)
			if from == to && matches != 0 {
				*failures = append(*failures, fmt.Sprintf("TransitionItem relationship schema accepts forbidden equal-state mutation %s -> %s", from, to))
			}
			if from != to && matches != 1 {
				*failures = append(*failures, fmt.Sprintf("TransitionItem relationship schema matches allowed pair %s -> %s %d times, want exactly once", from, to, matches))
			}
		}
	}
}

func matchingTransitionAlternatives(alternatives []any, from, to string) int {
	matches := 0
	for _, encoded := range alternatives {
		if lookup(encoded, "properties", "from_state", "const") == from && lookup(encoded, "properties", "to_state", "const") == to {
			matches++
		}
	}
	return matches
}

func checkPageTypes(value any, name string, failures *[]string) {
	itemsType := lookup(value, "properties", "items", "type")
	nextType := lookup(value, "properties", "next_cursor", "type")
	nextMinimum := lookup(value, "properties", "next_cursor", "minLength")
	if itemsType != "array" || nextType != "string" || nextMinimum != float64(1) {
		*failures = append(*failures, name+" does not constrain a non-null array and optional nonempty cursor")
	}
}

func checkHistoryItemTypes(value any, failures *[]string) {
	types, _ := lookup(value, "properties", "status_code", "type").([]any)
	checks := []bool{
		lookup(value, "properties", "id", "type") == "string",
		lookup(value, "properties", "id", "format") == "uuid",
		lookup(value, "properties", "scheduled_for", "format") == "date-time",
		lookup(value, "properties", "checked_at", "format") == "date-time",
		sameStringSet(anyStrings(types), []string{"integer", "null"}),
		lookup(value, "properties", "status_code", "minimum") == float64(100),
		lookup(value, "properties", "status_code", "maximum") == float64(599),
		lookup(value, "properties", "latency_ms", "type") == "integer",
		lookup(value, "properties", "latency_ms", "format") == "int64",
		lookup(value, "properties", "latency_ms", "minimum") == float64(0),
		sameStringSet(anyStringsFrom(value, "properties", "state", "enum"), []string{"healthy", "unhealthy"}),
		sameStringSet(anyStringsFrom(value, "properties", "error_type", "enum"), []string{"", "none", "timeout", "dns", "connection", "tls", "internal"}),
	}
	for _, valid := range checks {
		if !valid {
			*failures = append(*failures, "HistoryItem has incorrect UUID/time/status/latency/state/error types")
			return
		}
	}
}

func checkTransitionItemTypes(value any, failures *[]string) {
	checks := []bool{
		lookup(value, "properties", "id", "type") == "string",
		lookup(value, "properties", "id", "format") == "uuid",
		lookup(value, "properties", "scheduled_for", "format") == "date-time",
		lookup(value, "properties", "transitioned_at", "format") == "date-time",
		sameStringSet(anyStringsFrom(value, "properties", "from_state", "enum"), []string{"unknown", "healthy", "unhealthy"}),
		sameStringSet(anyStringsFrom(value, "properties", "to_state", "enum"), []string{"unknown", "healthy", "unhealthy"}),
	}
	for _, valid := range checks {
		if !valid {
			*failures = append(*failures, "TransitionItem has incorrect UUID/time/state types")
			return
		}
	}
}

func anyStringsFrom(value any, keys ...string) []string {
	values, _ := lookup(value, keys...).([]any)
	return anyStrings(values)
}

func checkExactObjectSchema(value any, name string, fields, required []string, failures *[]string) {
	schema, ok := value.(map[string]any)
	if !ok {
		*failures = append(*failures, name+" schema is missing")
		return
	}
	properties, _ := schema["properties"].(map[string]any)
	actualRequired, _ := schema["required"].([]any)
	if schema["type"] != "object" || schema["additionalProperties"] != false ||
		!sameStringSet(objectKeys(properties), fields) || !sameStringSet(anyStrings(actualRequired), required) {
		*failures = append(*failures, name+" is not the exact closed object contract")
	}
}

func parameterObjects(value any) []map[string]any {
	array, _ := value.([]any)
	objects := make([]map[string]any, 0, len(array))
	for _, entry := range array {
		if object, ok := entry.(map[string]any); ok {
			objects = append(objects, object)
		}
	}
	return objects
}

func parameterNames(values map[string]map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}

func objectKeys(values map[string]any) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	return keys
}

func anyStrings(values []any) []string {
	strings_ := make([]string, 0, len(values))
	for _, value := range values {
		if text, ok := value.(string); ok {
			strings_ = append(strings_, text)
		}
	}
	return strings_
}

func stringValue(value any) string {
	text, _ := value.(string)
	return text
}

func sameStringSet(actual, expected []string) bool {
	sort.Strings(actual)
	sort.Strings(expected)
	return slices.Equal(actual, expected)
}

func checkUniqueOperationIDs(document map[string]any, failures *[]string) {
	paths, _ := document["paths"].(map[string]any)
	seen := make(map[string]string)
	for path, encodedPath := range paths {
		pathObject, _ := encodedPath.(map[string]any)
		for _, method := range []string{"get", "post", "put", "patch", "delete"} {
			operation, ok := pathObject[method].(map[string]any)
			if !ok {
				continue
			}
			operationID, _ := operation["operationId"].(string)
			if operationID == "" {
				*failures = append(*failures, strings.ToUpper(method)+" "+path+" has no operationId")
				continue
			}
			current := strings.ToUpper(method) + " " + path
			if prior, duplicate := seen[operationID]; duplicate {
				*failures = append(*failures, fmt.Sprintf("operationId %q is shared by %s and %s", operationID, prior, current))
			}
			seen[operationID] = current
		}
	}
}

func lookup(value any, keys ...string) any {
	current := value
	for _, key := range keys {
		object, ok := current.(map[string]any)
		if !ok {
			return nil
		}
		current = object[key]
	}
	return current
}
