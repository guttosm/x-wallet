package middleware

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// NoRoute answers a request that no route of the router serves with a 404 and the standardized error
// response, where gin answers with a plain text. Set it with router.NoRoute.
//
// The middlewares of the router run before it, so the request line has the code, with the route
// "unmatched".
func NoRoute(c *gin.Context) {
	Abort(c, http.StatusNotFound, CodeRouteNotFound, "Route not found", nil)
}
