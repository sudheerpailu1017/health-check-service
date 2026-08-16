package api

import (
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"strings"
)

func tokenDigest(token string) [sha256.Size]byte {
	return sha256.Sum256([]byte(token))
}

func bearerAuthentication(expected [sha256.Size]byte) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			values := r.Header.Values("Authorization")
			if len(values) != 1 {
				writeUnauthorized(w)
				return
			}
			supplied, ok := strings.CutPrefix(values[0], "Bearer ")
			if !ok || supplied == "" {
				writeUnauthorized(w)
				return
			}
			suppliedDigest := tokenDigest(supplied)
			if subtle.ConstantTimeCompare(expected[:], suppliedDigest[:]) != 1 {
				writeUnauthorized(w)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func writeUnauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", "Bearer")
	writeError(w, unauthorizedError)
}
