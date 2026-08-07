package server

import (
	"bytes"
	"encoding/json"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"testing"

	generated_wes "github.com/calypr/turbine/apigen/server/wes"
)

func TestGeneratedWESRoutesCreateAndReadRun(t *testing.T) {
	t.Parallel()

	server := NewWESServer()
	handler := generated_wes.HandlerWithOptions(
		generated_wes.NewStrictHandler(server, nil),
		generated_wes.StdHTTPServerOptions{BaseURL: "/ga4gh/wes/v1"},
	)

	body := &bytes.Buffer{}
	writer := multipart.NewWriter(body)
	for name, value := range map[string]string{
		"workflow_type":         "CWL",
		"workflow_type_version": "v1.2",
		"workflow_url":          "https://example.test/workflow.cwl",
	} {
		if err := writer.WriteField(name, value); err != nil {
			t.Fatalf("write multipart field: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close multipart writer: %v", err)
	}

	create := httptest.NewRequest(http.MethodPost, "/ga4gh/wes/v1/runs", body)
	create.Header.Set("Content-Type", writer.FormDataContentType())
	createResponse := httptest.NewRecorder()
	handler.ServeHTTP(createResponse, create)
	if createResponse.Code != http.StatusOK {
		t.Fatalf("create status = %d, want %d: %s", createResponse.Code, http.StatusOK, createResponse.Body.String())
	}

	var runID struct {
		RunID string `json:"run_id"`
	}
	if err := json.NewDecoder(createResponse.Body).Decode(&runID); err != nil {
		t.Fatalf("decode create response: %v", err)
	}
	if runID.RunID == "" {
		t.Fatal("create response did not include run_id")
	}

	status := httptest.NewRequest(http.MethodGet, "/ga4gh/wes/v1/runs/"+runID.RunID+"/status", nil)
	statusResponse := httptest.NewRecorder()
	handler.ServeHTTP(statusResponse, status)
	if statusResponse.Code != http.StatusOK {
		t.Fatalf("status status = %d, want %d: %s", statusResponse.Code, http.StatusOK, statusResponse.Body.String())
	}
}
