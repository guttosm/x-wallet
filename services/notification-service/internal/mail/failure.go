package mail

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/textproto"
	"regexp"
	"strings"
	"time"

	"github.com/guttosm/x-wallet/pkg/logger"
)

// NotificationIDKey is the field with the id of an e-mail, the internal one.
const NotificationIDKey = "notification_id"

// sendError is a message that was not sent: what was being done, and why it failed.
type sendError struct {
	stage string
	err   error
}

func (e *sendError) Error() string { return e.stage + ": " + e.err.Error() }
func (e *sendError) Unwrap() error { return e.err }

// logFailure writes the line of a message the server did not take.
//
//   - name: the server, smtp or ses.
//   - start: when the call was made.
//   - id: the id of the message.
func logFailure(ctx context.Context, name string, start time.Time, id string, err error) {
	kind, cause := explain(err)

	logger.DependencyFailure(ctx, logger.DependencyCall{
		Name: name, Operation: "send_email", Duration: time.Since(start), Kind: kind, Err: cause,
	}, slog.String(NotificationIDKey, id))
}

// enhancedCode is the detailed status an SMTP server puts before its text, e.g. 5.1.1.
var enhancedCode = regexp.MustCompile(`^[245]\.\d{1,3}\.\d{1,3}\b`)

// explain tells how a message failed, and why in words that are safe to log.
//
// A server that refuses a message quotes the address, or the name before its @, which nothing can
// find in a free text. So an answer is told by its codes only, and the text of any other error,
// which never got an answer, is kept. An empty kind leaves it to the logger.
func explain(err error) (logger.DependencyKind, error) {
	stage := ""

	var failed *sendError
	if errors.As(err, &failed) {
		stage = failed.stage + ": "
	}

	// An answer of an SMTP server. 421 is the server going away, and not about the message
	var reply *textproto.Error
	if errors.As(err, &reply) {
		kind := logger.DependencyRefused
		if reply.Code == 421 {
			kind = logger.DependencyUnavailable
		}

		text := fmt.Sprintf("%sanswered %d", stage, reply.Code)
		if code := enhancedCode.FindString(reply.Msg); code != "" {
			text += " " + code
		}

		return kind, errors.New(text)
	}

	// An answer of the SES API, by the methods the errors of the AWS SDK have
	var api interface{ ErrorCode() string }
	if errors.As(err, &api) {
		kind := logger.DependencyRefused

		var answer interface{ HTTPStatusCode() int }
		if errors.As(err, &answer) &&
			(answer.HTTPStatusCode() >= http.StatusInternalServerError || answer.HTTPStatusCode() == http.StatusTooManyRequests) {
			kind = logger.DependencyUnavailable
		}

		return kind, errors.New(stage + "answered " + api.ErrorCode())
	}

	// A line that is not SMTP, which the error quotes after what is wrong with it
	var protocol textproto.ProtocolError
	if errors.As(err, &protocol) {
		problem, _, _ := strings.Cut(string(protocol), ":")

		return logger.DependencyInternal, errors.New(stage + "answered with a line that is not SMTP: " + problem)
	}

	return "", err
}
