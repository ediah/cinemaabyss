package main

import (
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"net/http/httputil"
	"net/url"
)

type Proxy struct {
	migration float32
	monoHandler http.Handler
	microHandler http.Handler
}

func (p Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if rand.Float32() >= p.migration {
		p.monoHandler.ServeHTTP(w, r)
	} else {
		p.microHandler.ServeHTTP(w, r)
	}
}

func newProxy(target string) http.Handler {
	u, err := url.Parse(target)
	if err != nil {
		log.Fatal(err)
	}
	return httputil.NewSingleHostReverseProxy(u)
}

func mkProxyFromEnv(migrationEnv, monoUrlEnv, microUrlEnv string) (Proxy, error) {
	monoUrl := os.Getenv(monoUrlEnv)
	microUrl := os.Getenv(microUrlEnv)
	migration := os.Getenv(migrationEnv)

	if monoUrl == "" || microUrl == "" || migration == "" {
		return Proxy{}, fmt.Errorf("Переменные окружения пусты. Очепятка или не заданы вовсе.")
	}

	percent, err := strconv.ParseInt(migration, 10, 8)
	if err != nil { return Proxy{}, err }
	if percent < 0 || percent > 100 {
		return Proxy{}, fmt.Errorf("Это не процент, а не пойми что.")
	}

	proxy := Proxy{
		migration: float32(percent) / 100,
		monoHandler: newProxy(monoUrl),
		microHandler: newProxy(microUrl),
	}

	return proxy, nil
}

func main() {
	movieProxy, err := mkProxyFromEnv("MOVIES_MIGRATION_PERCENT", "MONOLITH_URL", "MOVIES_SERVICE_URL")
	if err != nil {
		log.Fatal(err)
	}

	http.Handle("/api/movies", movieProxy)

	legacy := newProxy(os.Getenv("MONOLITH_URL"))

	http.Handle("/health", legacy)
	http.Handle("/api/users", legacy)
	http.Handle("/api/payments", legacy)
	http.Handle("/api/subscriptions", legacy)

	port := os.Getenv("PORT")
	if port == "" {
		port = "8000"
	}
	log.Printf("Starting server on port %s", port)
	log.Fatal(http.ListenAndServe(":"+port, nil))
}
