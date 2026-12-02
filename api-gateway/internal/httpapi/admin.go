package httpapi

import (
	"net/http"

	"api-gateway/web"
)

func adminHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeFileFS(w, r, web.FS, "admin.html")
	})
}
