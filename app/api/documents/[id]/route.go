package route

import (
	"net/http"
	"net/url"

	"github.com/Tuhin-SnapD/shardx/internal/nextapi"
)

func GET(w http.ResponseWriter, r *http.Request) {
	proxyDocument(w, r)
}

func PUT(w http.ResponseWriter, r *http.Request) {
	proxyDocument(w, r)
}

func DELETE(w http.ResponseWriter, r *http.Request) {
	proxyDocument(w, r)
}

func proxyDocument(w http.ResponseWriter, r *http.Request) {
	path := "/v1/documents/" + url.PathEscape(r.PathValue("id"))
	nextapi.ProxyPath(w, r, path)
}
