package route

import (
	"net/http"

	"github.com/Tuhin-SnapD/shardx/internal/nextapi"
)

func GET(w http.ResponseWriter, r *http.Request) {
	nextapi.ProxyPath(w, r, "/v1/cluster")
}

func POST(w http.ResponseWriter, r *http.Request) {
	nextapi.ProxyPath(w, r, "/v1/cluster/promote")
}
