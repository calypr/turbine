// Package wes builds a WES API client from a server base URL.
package wes

import (
	generated_wes "github.com/calypr/turbine/pkg/client/generated/wes"
)

// APIPath is the WES API v1 prefix the generated client is mounted at.
const APIPath = "/ga4gh/wes/v1"

// NewClient builds a WES client from a server base URL (e.g.
// "http://127.0.0.1:9080"), appending the WES API path. A trailing slash on
// the base URL is tolerated and collapsed.
func NewClient(baseURL string) (*generated_wes.Client, error) {
	return generated_wes.NewClient(trimTrailingSlash(baseURL) + APIPath)
}

func trimTrailingSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}
