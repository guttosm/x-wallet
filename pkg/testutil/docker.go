package testutil

import (
	"os"
	"runtime"
	"strings"
	"time"
)

// dockerDesktopPipe is where Docker Desktop listens on Windows.
const dockerDesktopPipe = "npipe:////./pipe/docker_engine"

// init points Testcontainers at Docker Desktop on Windows, unless DOCKER_HOST already says where
// Docker is.
//
// Without it Testcontainers looks for Docker by pinging the places it may be, once per test
// binary, and keeps the first answer for the whole binary. A full `go test` run starts every
// binary at once, and when Docker Desktop is too busy to answer one of those pings in time the
// search ends on "rootless Docker is not supported on Windows": every test of that binary that
// needs a container fails, and no retry can help, since the answer is kept. Naming the pipe skips
// the search.
func init() {
	if runtime.GOOS != "windows" || os.Getenv("DOCKER_HOST") != "" {
		return
	}

	_ = os.Setenv("DOCKER_HOST", dockerDesktopPipe)
}

// reaperRetries is how many more times a container is started after losing the race for the reaper.
const reaperRetries = 5

// retryOnReaperRace runs start again while it fails on the reaper of the session.
//
// Test binaries of one run start their first containers at the same moment, and each tries to
// start the reaper (Ryuk) of the session. The one that loses gets "wait for reaper: unexpected
// container status", although the reaper is fine: a second attempt finds it running. The reaper
// of a run can also be on its way out, removed a few seconds after its last client left, so the
// attempts wait longer each time, about 30 seconds in all. Any other error is returned at once.
func retryOnReaperRace(start func() error) error {
	err := start()

	for attempt := 1; attempt <= reaperRetries && err != nil && strings.Contains(err.Error(), "reaper"); attempt++ {
		time.Sleep(time.Duration(2*attempt) * time.Second)

		err = start()
	}

	return err
}
