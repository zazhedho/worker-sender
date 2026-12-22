package app

import (
	"net/http"

	"github.com/gin-gonic/gin"

	"worker-sender/internal/consumer/module"
)

func healthHandler(readiness *module.Readiness) http.Handler {
	router := gin.New()
	router.GET("/healthz", func(c *gin.Context) { c.String(http.StatusOK, "ok") })
	router.GET("/readyz", func(c *gin.Context) {
		if readiness == nil {
			c.String(http.StatusServiceUnavailable, "readiness not configured")
			return
		}
		if err := readiness.Check(c.Request.Context()); err != nil {
			c.String(http.StatusServiceUnavailable, "%s", err.Error())
			return
		}
		c.String(http.StatusOK, "ready")
	})
	return router
}
