package nextapi

import (
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

var client = &http.Client{Timeout: 15 * time.Second}

// ProxyPath forwards a Next.js Go route to the existing Go coordinator API.
// ShardX keeps one implementation of routing, validation, and search semantics.
func ProxyPath(w http.ResponseWriter, r *http.Request, path string) {
	origin := strings.TrimRight(strings.TrimSpace(os.Getenv("SHARDX_API_ORIGIN")), "/")
	if origin == "" {
		origin = "http://127.0.0.1:8080"
	}
	base, err := url.Parse(origin)
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" {
		writeError(w, http.StatusInternalServerError, "SHARDX_API_ORIGIN must be an HTTP or HTTPS URL")
		return
	}
	base.Path = strings.TrimRight(base.Path, "/") + path
	base.RawQuery = r.URL.RawQuery
	request, err := http.NewRequestWithContext(r.Context(), r.Method, base.String(), r.Body)
	if err != nil {
		writeError(w, http.StatusBadGateway, "could not create coordinator request")
		return
	}
	for name, values := range r.Header {
		if strings.EqualFold(name, "Host") || strings.EqualFold(name, "Connection") || strings.EqualFold(name, "Transfer-Encoding") {
			continue
		}
		for _, value := range values {
			request.Header.Add(name, value)
		}
	}

	response, err := client.Do(request)
	if err != nil {
		writeError(w, http.StatusBadGateway, "ShardX coordinator is unavailable")
		return
	}
	defer response.Body.Close()
	for name, values := range response.Header {
		if strings.EqualFold(name, "Connection") || strings.EqualFold(name, "Transfer-Encoding") || strings.EqualFold(name, "Content-Length") {
			continue
		}
		for _, value := range values {
			w.Header().Add(name, value)
		}
	}
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(response.StatusCode)
	if response.StatusCode != http.StatusNoContent {
		_, _ = io.Copy(w, response.Body)
	}
}

func writeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": message})
}
