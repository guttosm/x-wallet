package idempotency

import (
	"bytes"
	"net/http"

	"github.com/gin-gonic/gin"
)

// bufferedWriter keeps the response of the handler in memory, until the middleware decides
// what to do with it. The client must not see a success that the transaction then fails to commit.
// Headers are not buffered: they go to the real header map, which is sent with the response.
type bufferedWriter struct {
	gin.ResponseWriter

	status  int
	body    bytes.Buffer
	written bool
}

// newBufferedWriter creates a writer that holds back what is written to the original.
func newBufferedWriter(original gin.ResponseWriter) *bufferedWriter {
	return &bufferedWriter{ResponseWriter: original, status: http.StatusOK}
}

// WriteHeader records the status. Once the response started it can no longer change.
func (w *bufferedWriter) WriteHeader(code int) {
	if code > 0 && !w.written {
		w.status = code
	}
}

// WriteHeaderNow marks the response as started.
func (w *bufferedWriter) WriteHeaderNow() {
	w.written = true
}

// Write holds the data back.
func (w *bufferedWriter) Write(data []byte) (int, error) {
	w.written = true

	return w.body.Write(data)
}

// WriteString holds the text back.
func (w *bufferedWriter) WriteString(text string) (int, error) {
	w.written = true

	return w.body.WriteString(text)
}

// Status returns the status the response will have.
func (w *bufferedWriter) Status() int {
	return w.status
}

// Size returns how many bytes were written, or -1 if the response did not start.
func (w *bufferedWriter) Size() int {
	if !w.written {
		return -1
	}

	return w.body.Len()
}

// Written reports whether the handler started the response.
func (w *bufferedWriter) Written() bool {
	return w.written
}

// Flush does nothing: the response is sent when the middleware decides it.
func (w *bufferedWriter) Flush() {}

// isSuccess reports whether the handler answered with a 2xx status. A handler that sets no
// status at all answers 200, as it would without the middleware.
func (w *bufferedWriter) isSuccess() bool {
	return w.status >= http.StatusOK && w.status < http.StatusMultipleChoices
}

// flush sends the status and the body the handler wrote to the real response.
func (w *bufferedWriter) flush() {
	w.ResponseWriter.WriteHeader(w.status)

	// A status with no body, such as 204, is only recorded by the real writer. Gin sends it
	// when the request ends, so it must not be left to start the response with another status
	if w.body.Len() == 0 {
		if w.written {
			w.ResponseWriter.WriteHeaderNow()
		}

		return
	}

	_, _ = w.ResponseWriter.Write(w.body.Bytes())
}
